namespace Dcs.Cache.ConsoleApp;

// Bounded memory, logarithmic 1% buckets. Percentiles are bucket upper bounds.
public sealed class Histogram
{
    private const double Growth = 1.01;
    private static readonly double LogGrowth = Math.Log(Growth);
    private readonly long[] _bins = new long[4096];
    public long Count { get; private set; }
    public double SumMs { get; private set; }
    public double MinMs { get; private set; } = double.PositiveInfinity;
    public double MaxMs { get; private set; }
    public void Record(double ms)
    {
        if (!double.IsFinite(ms) || ms < 0) throw new ArgumentOutOfRangeException(nameof(ms));
        var bucket = Math.Clamp((int)Math.Ceiling(Math.Log(Math.Max(1, ms * 1000)) / LogGrowth), 0, _bins.Length - 1);
        _bins[bucket]++; Count++; SumMs += ms;
        MinMs = Math.Min(MinMs, ms); MaxMs = Math.Max(MaxMs, ms);
    }
    public void Merge(Histogram other)
    {
        for (var i = 0; i < _bins.Length; i++) _bins[i] += other._bins[i];
        Count += other.Count; SumMs += other.SumMs;
        MinMs = Math.Min(MinMs, other.MinMs); MaxMs = Math.Max(MaxMs, other.MaxMs);
    }
    public double? Percentile(double fraction)
    {
        if (fraction is < 0 or > 1 || !double.IsFinite(fraction)) throw new ArgumentOutOfRangeException(nameof(fraction));
        if (Count == 0) return null;
        var target = Math.Max(1, (long)Math.Ceiling(fraction * Count));
        long total = 0;
        for (var i = 0; i < _bins.Length; i++) { total += _bins[i]; if (total >= target) return Math.Min(MaxMs, Math.Pow(Growth, i) / 1000); }
        return MaxMs;
    }
    public object Summary() => new { Count, MeanMs = Count > 0 ? SumMs / Count : (double?)null, MinMs = Count > 0 ? MinMs : (double?)null, P50Ms = Percentile(.50), P95Ms = Percentile(.95), P99Ms = Percentile(.99), MaxMs = Count > 0 ? MaxMs : (double?)null, BucketRelativeError = .01 };
}
