using System.Globalization;

namespace Dcs.Cache.ConsoleApp;

public sealed record Options
{
    public string Command { get; private set; } = "query";
    public string Transport { get; private set; } = "rest";
    public string Protocol { get; private set; } = "json";
    public string Style { get; private set; } = "batch";
    public string? SnapshotRoot { get; private set; }
    public bool NegativeCache { get; private set; }
    public double ReloadEvery { get; private set; }
    public Uri Endpoint { get; private set; } = new("http://127.0.0.1:7196/");
    public int[] Concurrency { get; private set; } = [1, 8, 32];
    public int BatchSize { get; private set; } = 10;
    public double Duration { get; private set; } = 15;
    public double Warmup { get; private set; } = 3;
    public double Rate { get; private set; }
    public double HitRatio { get; private set; } = .5;
    public double Timeout { get; private set; } = 10;
    public double? MaxP99 { get; private set; }
    public string Workload { get; private set; } = "mixed";
    public string Distribution { get; private set; } = "uniform";
    public int Seed { get; private set; } = 42;
    public string? Manifest { get; private set; }
    public string Output { get; private set; } = "benchmarks/results/stress.json";
    public int? ServerPid { get; private set; }
    public string DataDir { get; private set; } = "benchmarks/data";
    public int WealthCount { get; private set; } = 1_000_000;
    public int PaymentCount { get; private set; } = 10_000;
    public int GeoCount { get; private set; } = 10_000;
    public long Account { get; private set; } = 10000000001;
    public double Latitude { get; private set; } = -26.2041;
    public double Longitude { get; private set; } = 28.0473;
    public double Distance { get; private set; } = 500;

    public static Options Parse(string[] args)
    {
        var o = new Options();
        if (args.Length == 0) return o;
        if (args[0] is "--help" or "-h" or "help") return o with { Command = "help" };
        if (Uri.TryCreate(args[0], UriKind.Absolute, out var legacy) && legacy.Scheme is "http" or "https") return o with { Endpoint = legacy };
        o.Command = args[0];
        if (o.Command is not ("query" or "stress" or "prepare-data")) throw new ArgumentException("Expected query, stress or prepare-data. Use --help.");
        var seen = new HashSet<string>();
        for (var i = 1; i < args.Length; i += 2)
        {
            var name = args[i];
            if (i + 1 == args.Length || !seen.Add(name)) throw new ArgumentException($"Missing or duplicate option: {name}");
            var value = args[i + 1];
            int Integer() => int.Parse(value, CultureInfo.InvariantCulture);
            double Number() => double.Parse(value, CultureInfo.InvariantCulture);
            switch (name)
            {
                case "--url": o.Endpoint = new Uri(value, UriKind.Absolute); break;
                case "--transport": o.Transport = value; break;
                case "--protocol": o.Protocol = value; break;
                case "--style": o.Style = value; break;
                case "--snapshot-root": o.SnapshotRoot = value; break;
                case "--negative-cache": o.NegativeCache = bool.Parse(value); break;
                case "--reload-every": o.ReloadEvery = Number(); break;
                case "--concurrency": o.Concurrency = value.Split(',').Select(v => int.Parse(v, CultureInfo.InvariantCulture)).ToArray(); break;
                case "--batch-size": o.BatchSize = Integer(); break;
                case "--duration": o.Duration = Number(); break;
                case "--warmup": o.Warmup = Number(); break;
                case "--rate": o.Rate = Number(); break;
                case "--hit-ratio": o.HitRatio = Number(); break;
                case "--timeout": o.Timeout = Number(); break;
                case "--max-p99-ms": o.MaxP99 = Number(); break;
                case "--workload": o.Workload = value; break;
                case "--distribution": o.Distribution = value; break;
                case "--seed": o.Seed = Integer(); break;
                case "--manifest": o.Manifest = value; break;
                case "--output": o.Output = value; break;
                case "--server-pid": o.ServerPid = Integer(); break;
                case "--data-dir": o.DataDir = value; break;
                case "--wealth-count": o.WealthCount = Integer(); break;
                case "--payment-count": o.PaymentCount = Integer(); break;
                case "--geo-count": o.GeoCount = Integer(); break;
                case "--account": o.Account = long.Parse(value, CultureInfo.InvariantCulture); break;
                case "--latitude": o.Latitude = Number(); break;
                case "--longitude": o.Longitude = Number(); break;
                case "--distance": o.Distance = Number(); break;
                default: throw new ArgumentException($"Unknown option: {name}");
            }
        }
        if (o.Concurrency.Length == 0 || o.Concurrency.Any(c => c is < 1 or > 1024)) throw new ArgumentException("Concurrency must be 1..1024.");
        if (o.BatchSize is < 1 or > 1000) throw new ArgumentException("Batch size must be 1..1000.");
        if (!double.IsFinite(o.Duration) || o.Duration is < .1 or > 86400 || !double.IsFinite(o.Warmup) || o.Warmup is < 0 or > 3600) throw new ArgumentException("Invalid duration or warmup seconds.");
        if (!double.IsFinite(o.Rate) || o.Rate is < 0 or > 1_000_000 || !double.IsFinite(o.HitRatio) || o.HitRatio is < 0 or > 1) throw new ArgumentException("Invalid rate or hit ratio.");
        if (!double.IsFinite(o.Timeout) || o.Timeout is <= 0 or > 300 || o.MaxP99 is double p99 && (!double.IsFinite(p99) || p99 <= 0)) throw new ArgumentException("Invalid timeout or P99 limit.");
        if (o.Workload is not ("mixed" or "wealth" or "payment" or "geo") || o.Distribution is not ("uniform" or "hot")) throw new ArgumentException("Invalid workload or distribution.");
        if (o.WealthCount is < 1 or > 100_000_000 || o.PaymentCount is < 1 or > 10_000_000 || o.GeoCount is < 1 or > 1_000_000) throw new ArgumentException("Invalid dataset size.");
        if (o.ServerPid is <= 0) throw new ArgumentException("Invalid server PID.");
        if(o.Transport is not("rest" or "mmap" or "auto")||o.Protocol is not("json" or "binary")||o.Style is not("batch" or "direct"))throw new ArgumentException("Invalid transport/protocol/style.");
        if(o.Transport!="rest"&&string.IsNullOrWhiteSpace(o.SnapshotRoot))throw new ArgumentException("--snapshot-root is required for mmap/auto.");
        if(o.Style=="direct"&&o.Workload!="wealth")throw new ArgumentException("Direct style currently benchmarks primitive wealth lookups; use --workload wealth.");
        if(!double.IsFinite(o.ReloadEvery)||o.ReloadEvery<0)throw new ArgumentException("Invalid reload interval.");
        return o;
    }

    public const string Help = """
    DCS Cache console (all queries go through Dcs.MemLib)
      query [--url URL] [--account INT64] [--latitude DEG] [--longitude DEG] [--distance METRES]
      prepare-data --data-dir DIR [--wealth-count 1000000] [--payment-count 10000] [--geo-count 10000]
      stress [--url URL] [--concurrency 1,8,32] [--batch-size 10]
             [--duration 15] [--warmup 3] [--rate 0] [--hit-ratio 0.5]
             [--workload mixed|wealth|payment|geo] [--distribution uniform|hot]
             [--manifest DIR/workload.json] [--seed 42] [--timeout 10]
             [--transport rest|mmap|auto] [--snapshot-root DIR] [--protocol json|binary]
             [--style batch|direct] [--negative-cache true|false] [--reload-every SECONDS]
             [--server-pid PID] [--output benchmarks/results/stress.json] [--max-p99-ms N]
    Duration/warmup are seconds PER concurrency step. Rate is global batch requests/sec;
    0 = closed-loop maximum throughput, positive = scheduled open-loop with bounded admission.
    Default correctness oracle matches the bundled data/ fixtures. Use a generated manifest
    when the server loads generated data. All outcomes and fetched values are checked.
    Exit: 0 pass, 1 setup/usage error, 2 stress errors/mismatches/drops/latency gate, 130 canceled.
    """;
}
