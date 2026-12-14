using Dcs.MemLib;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text.Json;

namespace Dcs.Cache.ConsoleApp;

public static class StressRunner
{
    public static async Task<int> RunAsync(Options options, FixtureModel model, DcsCacheClient cache, HttpClient http, CancellationToken ct,object? clientSetup=null)
    {
        var startedUtc = DateTimeOffset.UtcNow;
        using var setupDeadline = CancellationTokenSource.CreateLinkedTokenSource(ct);
        setupDeadline.CancelAfter(TimeSpan.FromSeconds(options.Timeout));
        var statusUrl = new Uri(new Uri(options.Endpoint.AbsoluteUri.TrimEnd('/') + "/"), "v1/datasets");
        using var statusResponse = await http.GetAsync(statusUrl, setupDeadline.Token);
        statusResponse.EnsureSuccessStatusCode();
        using var status = JsonDocument.Parse(await statusResponse.Content.ReadAsStringAsync(setupDeadline.Token));
        var counts = status.RootElement.GetProperty("datasets").EnumerateArray().ToDictionary(d => d.GetProperty("contract").GetProperty("name").GetString()!, d => d.GetProperty("record_count").GetInt64());
        if (counts.GetValueOrDefault("wealth_clients") != model.WealthRecords || counts.GetValueOrDefault("payment_frequency") != model.PaymentCount || counts.GetValueOrDefault("geo_locations") != model.GeoCount)
            throw new InvalidOperationException("Server counts do not match workload manifest. Start it with matching data or provide --manifest.");
        // Reject an incorrect oracle before measuring. Full results are also verified under load.
        var preflight = new WorkerStats();
        await new Workload(Options.Parse(["stress", "--batch-size", "100", "--seed", options.Seed.ToString(CultureInfo.InvariantCulture)]), model, 0).ExecuteAsync(cache, preflight, ct);
        if (preflight.Mismatches != 0) throw new InvalidOperationException("Preflight correctness check failed: "+JsonSerializer.Serialize(preflight.Errors));
        long? primitiveAllocations=null;
        if(options.Transport=="mmap")
        {
            for(var i=0;i<1000;i++)_ = cache.WealthClients.Exists(model.AccountAt(i%model.WealthCount));
            var random=new Random(options.Seed);var before=GC.GetAllocatedBytesForCurrentThread();
            for(var i=0;i<100000;i++)if(!cache.WealthClients.Exists(model.AccountAt(random.Next(model.WealthCount))))throw new InvalidOperationException("Primitive mmap correctness failed.");
            primitiveAllocations=GC.GetAllocatedBytesForCurrentThread()-before;
            Console.WriteLine($"Primitive mmap exists: {primitiveAllocations} managed bytes / 100,000 calls (including handle acquisition).");
        }
        Console.WriteLine($"Verified datasets: wealth={model.WealthRecords:N0}, payment={model.PaymentCount:N0}, geo={model.GeoCount:N0}");
        Console.WriteLine($"{options.Transport}/{options.Protocol}/{options.Style}; {(options.Rate == 0 ? "closed-loop saturation" : $"open-loop {options.Rate:N0} batches/sec")}; batch={options.BatchSize}, workload={options.Workload}, hit ratio={options.HitRatio:P0}");
        var phases = new List<PhaseResult>();
        var admin=options.ReloadEvery>0?new DcsAdminClient(http,options.Endpoint,Environment.GetEnvironmentVariable("DCS_ADMIN_TOKEN")??throw new ArgumentException("DCS_ADMIN_TOKEN is required for reload testing.")):null;
        var interrupted = false;
        foreach (var concurrency in options.Concurrency)
        {
            if (ct.IsCancellationRequested) { interrupted = true; break; }
            Console.WriteLine($"Concurrency {concurrency}: warmup {options.Warmup}s, measure {options.Duration}s");
            if (options.Warmup > 0)
            {
                var warmup = await RunPhaseAsync(options, model, cache, concurrency, options.Warmup, ct);
                if (ct.IsCancellationRequested) { interrupted = true; break; }
                if (warmup.FailedRequests + warmup.Mismatches + warmup.CanceledRequests > 0) throw new InvalidOperationException("Warmup failed; check server availability/correctness.");
            }
            if (ct.IsCancellationRequested) { interrupted = true; break; }
            var phase = await RunPhaseAsync(options, model, cache, concurrency, options.Duration, ct,admin);
            phases.Add(phase);
            Console.WriteLine($"  {phase.RequestsPerSecond:N0} req/s, {phase.OperationsPerSecond:N0} ops/s, p99={phase.P99Ms:N3}ms, failed={phase.FailedRequests}, mismatches={phase.Mismatches}, dropped={phase.DroppedRequests}");
            if (ct.IsCancellationRequested) { interrupted = true; break; }
        }
        var passed = !interrupted && phases.Count == options.Concurrency.Length && phases.All(p => p.Passed);
        var report = new
        {
            ReportVersion = 2, StartedUtc = startedUtc, FinishedUtc = DateTimeOffset.UtcNow, Passed = passed, Interrupted = interrupted,
            Environment = new { Runtime = RuntimeInformation.FrameworkDescription, OS = RuntimeInformation.OSDescription, Architecture = RuntimeInformation.ProcessArchitecture.ToString(), LogicalProcessors = Environment.ProcessorCount, Stopwatch.Frequency,ServerGC=System.Runtime.GCSettings.IsServerGC },
            Options = options, Dataset = model, ServerStatusBeforeTest = status.RootElement.Clone(),ClientSetup=clientSetup,ClientActiveMappedBytes=cache.LocalMappedBytes,PrimitiveExistsAllocatedBytes=primitiveAllocations,PrimitiveAllocationTestCalls=primitiveAllocations is null?0:100000,
            Notes = new[] { "Batch latency includes client construction, selected transport, decoding and verification; it is not individual lookup latency. Direct mode times a group of primitive calls.", "Histograms use 1% logarithmic buckets with a 1 microsecond floor; all completed/failed/canceled requests are included.", "Closed-loop load self-throttles during stalls. Open-loop scheduled latency includes scheduling delay; dropped arrivals have no latency sample.", "Throughput includes drain time. Warmup and client setup are recorded separately. Mmap and REST read the same immutable files; startup validation warms file pages.", "Mapped working sets may share physical file-backed pages: do not sum server/client working sets as unique RAM. Private bytes are process commit, not resident private pages. Virtual bytes are not physical RAM." },
            Phases = phases
        };
        var output = Path.GetFullPath(options.Output);
        Directory.CreateDirectory(Path.GetDirectoryName(output)!);
        await File.WriteAllTextAsync(output, JsonSerializer.Serialize(report, FixtureModel.JsonOptions));
        var csv = "concurrency,requests_per_second,operations_per_second,p50_ms,p95_ms,p99_ms,failed_requests,mismatches,dropped_requests,passed\n";
        foreach (var p in phases) csv += FormattableString.Invariant($"{p.Concurrency},{p.RequestsPerSecond:F3},{p.OperationsPerSecond:F3},{p.P50Ms:F6},{p.P95Ms:F6},{p.P99Ms:F6},{p.FailedRequests},{p.Mismatches},{p.DroppedRequests},{p.Passed}\n");
        await File.WriteAllTextAsync(Path.ChangeExtension(output, ".csv"), csv);
        Console.WriteLine($"{(passed ? "PASS" : interrupted ? "CANCELED" : "FAIL")}: report {output}");
        return interrupted ? 130 : passed ? 0 : 2;
    }

    public static async Task<PhaseResult> RunPhaseAsync(Options o, FixtureModel model, DcsCacheClient cache, int concurrency, double duration, CancellationToken ct,DcsAdminClient? admin=null)
    {
        var stats = Enumerable.Range(0, concurrency).Select(_ => new WorkerStats()).ToArray();
        var workloads = Enumerable.Range(0, concurrency).Select(i => new Workload(o, model, i)).ToArray();
        using var sampler = new ResourceSampler(o.ServerPid);
        using var sampling = new CancellationTokenSource();
        var monitor = sampler.MonitorAsync(sampling.Token);
        var start = Stopwatch.GetTimestamp();
        var httpStart=cache.RemoteRequestCount;
        var end = start + (long)(duration * Stopwatch.Frequency);
        using var reloadStop=CancellationTokenSource.CreateLinkedTokenSource(ct);
        long reloads=0,reloadFailures=0;
        var reloadTask=admin is null||o.ReloadEvery<=0?Task.CompletedTask:Task.Run(async()=>
        {
            try
            {
                while(true)
                {
                    await Task.Delay(TimeSpan.FromSeconds(o.ReloadEvery),reloadStop.Token);
                    if(Stopwatch.GetTimestamp()>=end)break;
                    try{var operation=await admin.ReloadAsync(1,Guid.NewGuid().ToString(),ct);await admin.WaitForActiveAsync(Guid.Parse(operation.GetProperty("operation_id").GetString()!),TimeSpan.FromSeconds(180),ct);reloads++;}
                    catch(OperationCanceledException)when(ct.IsCancellationRequested){break;}
                    catch(Exception ex)when(ex is DcsTransportException or DcsProtocolException or OperationCanceledException or HttpRequestException){reloadFailures++;}
                }
            }catch(OperationCanceledException)when(reloadStop.IsCancellationRequested){}
        },CancellationToken.None);
        long offered = 0, dropped = 0;
        async Task Execute(int index, long scheduled)
        {
            var actual = Stopwatch.GetTimestamp();
            var s = stats[index]; s.Requests++;
            try { await workloads[index].ExecuteAsync(cache, s, ct).ConfigureAwait(false); }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { s.CanceledRequests++; s.Error("caller_canceled"); }
            catch (Exception ex) when (ex is DcsTransportException or DcsProtocolException or DcsLookupException or DcsDatasetUnavailableException or DcsSnapshotCorruptException or DcsSchemaMismatchException)
            { s.FailedRequests++; s.Error(ex is DcsTransportException transport && transport.StatusCode is not null ? $"http_{(int)transport.StatusCode}" : ex.GetType().Name); }
            finally
            {
                var finish = Stopwatch.GetTimestamp();
                s.Latency.Record(Stopwatch.GetElapsedTime(actual, finish).TotalMilliseconds);
                s.ScheduledLatency.Record(Stopwatch.GetElapsedTime(scheduled, finish).TotalMilliseconds);
            }
        }
        try
        {
            if (o.Rate == 0)
            {
                var workers = Enumerable.Range(0, concurrency).Select(index => Task.Run(async () =>
                {
                    while (!ct.IsCancellationRequested && Stopwatch.GetTimestamp() < end)
                        await Execute(index, Stopwatch.GetTimestamp());
                }, CancellationToken.None)).ToArray();
                await Task.WhenAll(workers);
                offered = stats.Sum(s => s.Requests);
            }
            else
            {
                var free = new ConcurrentQueue<int>(Enumerable.Range(0, concurrency));
                var slots = Enumerable.Repeat(Task.CompletedTask, concurrency).ToArray();
                async Task RunSlot(int index, long scheduled)
                {
                    try { await Execute(index, scheduled); }
                    finally { free.Enqueue(index); }
                }
                var arrivals = (long)Math.Ceiling(duration * o.Rate);
                for (long arrival = 0; arrival < arrivals && !ct.IsCancellationRequested; arrival++)
                {
                    var scheduled = start + (long)(arrival / o.Rate * Stopwatch.Frequency);
                    if (!await WaitUntilAsync(scheduled, ct)) break;
                    offered++;
                    // Do not send a catch-up burst after the scheduling window ends.
                    if (Stopwatch.GetTimestamp() >= end || !free.TryDequeue(out var index)) { dropped++; continue; }
                    slots[index] = RunSlot(index, scheduled);
                }
                await Task.WhenAll(slots);
                // A low-rate phase must not end early just because its last arrival drained.
                await WaitUntilAsync(end, ct);
            }
        }
        finally { reloadStop.Cancel();await reloadTask;sampling.Cancel(); await monitor; }
        var elapsed = Stopwatch.GetElapsedTime(start).TotalSeconds;
        var total = new WorkerStats(); foreach (var s in stats) total.Merge(s);
        var resources = sampler.Finish(elapsed);
        var scheduledP99 = total.ScheduledLatency.Percentile(.99);
        var actualHttp=cache.RemoteRequestCount-httpStart;
        return new PhaseResult(concurrency, o.BatchSize, duration, elapsed, offered, dropped, total, resources,actualHttp,reloads,reloadFailures,
            !ct.IsCancellationRequested && reloadFailures==0 && total.Requests > 0 && total.FailedRequests == 0 && total.CanceledRequests == 0 && total.Mismatches == 0 && dropped == 0 && (o.Transport!="mmap"||actualHttp==0) && (o.MaxP99 is null || scheduledP99 <= o.MaxP99));
    }

    private static async Task<bool> WaitUntilAsync(long timestamp, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            var now = Stopwatch.GetTimestamp();
            if (now >= timestamp) return true;
            var remainingMs = Stopwatch.GetElapsedTime(now, timestamp).TotalMilliseconds;
            if (remainingMs > 2)
            {
                try { await Task.Delay(TimeSpan.FromMilliseconds(remainingMs - 1), ct); }
                catch (OperationCanceledException) when (ct.IsCancellationRequested) { return false; }
            }
            else await Task.Yield();
        }
        return false;
    }
}

public sealed class PhaseResult
{
    public int Concurrency { get; }
    public double SchedulingWindowSeconds { get; }
    public double ElapsedIncludingDrainSeconds { get; }
    public long OfferedRequests { get; }
    public long DroppedRequests { get; }
    public long Requests { get; }
    public long SuccessfulRequests { get; }
    public long FailedRequests { get; }
    public long CanceledRequests { get; }
    public long MismatchedRequests { get; }
    public double RequestErrorRatio { get; }
    public double OfferedFailureRatio { get; }
    public long ValidatedOperations { get; }
    public long AttemptedOperations { get; }
    public long DroppedOperations { get; }
    public long Mismatches { get; }
    public long Found { get; }
    public long NotFound { get; }
    public ulong? MinGeneration { get; }
    public ulong? MaxGeneration { get; }
    public double RequestsPerSecond { get; }
    public double OperationsPerSecond { get; }
    public double? P50Ms { get; }
    public double? P95Ms { get; }
    public double? P99Ms { get; }
    public double? ScheduledP99Ms { get; }
    public object RequestLatency { get; }
    public object ScheduledRequestLatency { get; }
    public object Resources { get; }
    public Dictionary<string, long> Errors { get; }
    public object OperationMix { get; }
    public bool Passed { get; }
    public long ActualHttpLookupRequests{get;}
    public long AdminReloadsCompleted{get;}
    public long AdminReloadFailures{get;}

    internal PhaseResult(int concurrency, int batchSize, double duration, double elapsed, long offered, long dropped, WorkerStats stats, object resources,long actualHttp,long reloads,long reloadFailures, bool passed)
    {
        Concurrency = concurrency; SchedulingWindowSeconds = duration; ElapsedIncludingDrainSeconds = elapsed;
        OfferedRequests = offered; DroppedRequests = dropped; Requests = stats.Requests;
        FailedRequests = stats.FailedRequests; CanceledRequests = stats.CanceledRequests; MismatchedRequests = stats.MismatchedRequests;
        SuccessfulRequests = Requests - FailedRequests - CanceledRequests - MismatchedRequests;
        RequestErrorRatio = Requests > 0 ? (FailedRequests + CanceledRequests + MismatchedRequests) / (double)Requests : 0;
        OfferedFailureRatio = offered > 0 ? (FailedRequests + CanceledRequests + MismatchedRequests + dropped) / (double)offered : 0;
        ValidatedOperations = stats.Operations; Mismatches = stats.Mismatches; Found = stats.Hits; NotFound = stats.Misses;
        AttemptedOperations = stats.Kinds.Sum();
        DroppedOperations = dropped * batchSize;
        MinGeneration = stats.MinGeneration == ulong.MaxValue && stats.MaxGeneration == 0 ? null : stats.MinGeneration;
        MaxGeneration = stats.MaxGeneration == 0 ? null : stats.MaxGeneration;
        RequestsPerSecond = SuccessfulRequests / elapsed; OperationsPerSecond = (ValidatedOperations - Mismatches) / elapsed;
        P50Ms = stats.Latency.Percentile(.50); P95Ms = stats.Latency.Percentile(.95); P99Ms = stats.Latency.Percentile(.99);
        ScheduledP99Ms = stats.ScheduledLatency.Percentile(.99);
        RequestLatency = stats.Latency.Summary(); ScheduledRequestLatency = stats.ScheduledLatency.Summary();
        Resources = resources; Errors = stats.Errors; Passed = passed;
        ActualHttpLookupRequests=actualHttp;
        AdminReloadsCompleted=reloads;AdminReloadFailures=reloadFailures;
        OperationMix = new { WealthExists = stats.Kinds[0], PaymentFetch = stats.Kinds[1], GeoExists = stats.Kinds[2], GeoIsCloseTo = stats.Kinds[3] };
    }
}
