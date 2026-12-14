using Dcs.MemLib;

namespace Dcs.Cache.ConsoleApp;

public sealed class WorkerStats
{
    public long Requests, FailedRequests, CanceledRequests, MismatchedRequests, Operations, Mismatches, Hits, Misses;
    public ulong MinGeneration = ulong.MaxValue, MaxGeneration;
    public readonly long[] Kinds = new long[4];
    public readonly Dictionary<string, long> Errors = new();
    public readonly Histogram Latency = new(), ScheduledLatency = new();
    public void Error(string category) => Errors[category] = Errors.GetValueOrDefault(category) + 1;
    public void Merge(WorkerStats other)
    {
        Requests += other.Requests; FailedRequests += other.FailedRequests; CanceledRequests += other.CanceledRequests;
        MismatchedRequests += other.MismatchedRequests;
        Operations += other.Operations; Mismatches += other.Mismatches; Hits += other.Hits; Misses += other.Misses;
        MinGeneration = Math.Min(MinGeneration, other.MinGeneration); MaxGeneration = Math.Max(MaxGeneration, other.MaxGeneration);
        for (var i = 0; i < Kinds.Length; i++) Kinds[i] += other.Kinds[i];
        foreach (var (key, count) in other.Errors) Errors[key] = Errors.GetValueOrDefault(key) + count;
        Latency.Merge(other.Latency); ScheduledLatency.Merge(other.ScheduledLatency);
    }
}

public sealed class Workload(Options options, FixtureModel model, int worker)
{
    private readonly Random _random = new(unchecked(options.Seed + worker * 7919));
    private int Index(int count) => options.Distribution == "hot" && _random.NextDouble() < .8 ? _random.Next(Math.Min(count, 1024)) : _random.Next(count);

    public async Task ExecuteAsync(DcsCacheClient cache, WorkerStats stats, CancellationToken ct)
    {
        if(options.Style=="direct")
        {
            var mismatch=false;
            for(var i=0;i<options.BatchSize;i++)
            {
                ct.ThrowIfCancellationRequested();var hit=_random.NextDouble()<options.HitRatio;var index=Index(model.WealthCount);var account=hit?model.AccountAt(index):model.MissingAccountAt(index);stats.Kinds[0]++;
                var found=options.Transport=="mmap"?cache.WealthClients.Exists(account):await cache.WealthClients.ExistsAsync(account,ct).ConfigureAwait(false);
                if(found!=hit){mismatch=true;stats.Mismatches++;stats.Error("result_mismatch");}if(found)stats.Hits++;else stats.Misses++;stats.Operations++;
            }
            if(mismatch)stats.MismatchedRequests++;return;
        }
        var batch = cache.CreateBatch();
        var checks = new Check[options.BatchSize];
        for (var i = 0; i < checks.Length; i++)
        {
            var hit = _random.NextDouble() < options.HitRatio;
            var kind = options.Workload switch { "wealth" => 0, "payment" => 1, "geo" => _random.Next(2, 4), _ => _random.Next(10) switch { < 6 => 0, < 8 => 1, 8 => 2, _ => 3 } };
            stats.Kinds[kind]++;
            if (kind == 0)
            {
                var index = Index(model.WealthCount);
                var account = hit ? model.AccountAt(index) : model.MissingAccountAt(index);
                checks[i] = new(batch.WealthClients.Exists(account), null, hit, null,kind);
            }
            else if (kind == 1)
            {
                var index = Index(model.PaymentCount);
                var account = hit ? model.AccountAt(index) : model.MissingAccountAt(index);
                checks[i] = new(null, batch.PaymentFrequency.Fetch(account), hit, hit ? model.PaymentAt(index) : null,kind);
            }
            else
            {
                var key = hit ? model.GeoAt(Index(model.GeoCount)) : new GeoLocationKey(60, -120, true);
                checks[i] = new(kind == 2 ? batch.GeoLocations.Exists(key.Latitude, key.Longitude, key.Accurate)
                    : batch.GeoLocations.IsCloseTo(key.Latitude + (hit ? .0001 : 0), key.Longitude, 250), null, hit, null,kind);
            }
        }
        await batch.SubmitAsync(ct).ConfigureAwait(false);
        var mismatched = false;
        foreach (var check in checks)
        {
            var status = check.Boolean is not null ? check.Boolean.Result.Status : check.Payment!.Result.Status;
            var generation = check.Boolean is not null ? check.Boolean.Result.Generation : check.Payment!.Result.Generation;
            stats.MinGeneration = Math.Min(stats.MinGeneration, generation); stats.MaxGeneration = Math.Max(stats.MaxGeneration, generation);
            var expected = check.Hit ? LookupStatus.Found : LookupStatus.NotFound;
            var correct = status == expected;
            if (correct && check.Payment is not null) correct = check.Payment.Value == check.ExpectedPayment;
            if (!correct) { mismatched = true; stats.Mismatches++; stats.Error($"result_mismatch_kind_{check.Kind}_expected_{expected}_actual_{status}"); }
            if (status == LookupStatus.Found) stats.Hits++;
            else if (status == LookupStatus.NotFound) stats.Misses++;
            stats.Operations++;
        }
        if (mismatched) stats.MismatchedRequests++;
    }

    private readonly record struct Check(LookupHandle<bool>? Boolean, LookupHandle<PaymentFrequencyValue?>? Payment, bool Hit, PaymentFrequencyValue? ExpectedPayment,int Kind);
}
