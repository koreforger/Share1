using Dcs.MemLib;
using Dcs.Cache.ConsoleApp;
using System.Text.Json;
using System.Text.Json.Serialization;

try
{
    var options = Options.Parse(args);
    if (options.Command == "help") { Console.WriteLine(Options.Help); return 0; }
    if (options.Command == "prepare-data")
    {
        FixtureModel.Generate(options.DataDir, options.WealthCount, options.PaymentCount, options.GeoCount);
        return 0;
    }
    using var cancellation = new CancellationTokenSource();
    ThreadPool.GetMinThreads(out var workerThreads,out var ioThreads);ThreadPool.SetMinThreads(Math.Max(workerThreads,options.Concurrency.Max()+4),ioThreads);
    Console.CancelKeyPress += (_, e) => { e.Cancel = true; cancellation.Cancel(); };
    using var handler = new SocketsHttpHandler
    {
        MaxConnectionsPerServer = options.Concurrency.Max(),
        PooledConnectionLifetime = TimeSpan.FromMinutes(5),
        AllowAutoRedirect = false
    };
    using var http = new HttpClient(handler) { Timeout = Timeout.InfiniteTimeSpan };
    if(Environment.GetEnvironmentVariable("DCS_READER_TOKEN")is string readerToken)http.DefaultRequestHeaders.Authorization=new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer",readerToken);
    var setupStart=System.Diagnostics.Stopwatch.GetTimestamp();var setupAllocated=GC.GetTotalAllocatedBytes();
    using var cache = new DcsCacheClient(http, options.Endpoint, TimeSpan.FromSeconds(options.Timeout),new DcsCacheOptions{Mode=options.Transport switch{"mmap"=>CacheAccessMode.LocalOnly,"auto"=>CacheAccessMode.Auto,_=>CacheAccessMode.RemoteOnly},LocalSnapshotRoot=options.SnapshotRoot,UseBinaryProtocol=options.Protocol=="binary",EnableNegativeCache=options.NegativeCache});
    using var process=System.Diagnostics.Process.GetCurrentProcess();process.Refresh();
    var setup=new{ElapsedMs=System.Diagnostics.Stopwatch.GetElapsedTime(setupStart).TotalMilliseconds,AllocatedBytes=GC.GetTotalAllocatedBytes()-setupAllocated,PrivateBytes=process.PrivateMemorySize64,WorkingSetBytes=process.WorkingSet64,ProcessPeakWorkingSetBytes=process.PeakWorkingSet64,MappedBytes=cache.LocalMappedBytes};
    if (options.Command == "query")
    {
        var batch = cache.CreateBatch();
        var wealth = batch.WealthClients.Exists(options.Account);
        var payment = batch.PaymentFrequency.Fetch(options.Account);
        var location = batch.GeoLocations.IsCloseTo(options.Latitude, options.Longitude, options.Distance);
        await batch.SubmitAsync(cancellation.Token);
        Console.WriteLine(JsonSerializer.Serialize(new { account = options.Account, wealth = wealth.Result, payment = payment.Result, nearby = location.Result }, new JsonSerializerOptions { WriteIndented = true, Converters = { new JsonStringEnumConverter() } }));
        return 0;
    }
    var model = options.Manifest is null ? FixtureModel.Bundled : FixtureModel.Load(options.Manifest);
    return await StressRunner.RunAsync(options, model, cache, http, cancellation.Token,setup);
}
catch (OperationCanceledException) { Console.Error.WriteLine("Canceled."); return 130; }
catch (Exception ex) { Console.Error.WriteLine($"{ex.GetType().Name}: {ex.Message}"); return 1; }
