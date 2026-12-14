using System.Diagnostics;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Sockets;
using System.Reflection;
using System.Security.Cryptography;
using System.Text.Json;
using Dcs.Cache.ConsoleApp;
using Dcs.MemLib;

return await Pressure.RunAsync(args);

internal static class Pressure
{
    private static readonly CancellationTokenSource Stop=new();
    private const long Pool=4_000_000_000,Control=8_000_000_000,Probe=9_000_000_000;
    private static readonly JsonSerializerOptions Json=new(){WriteIndented=true};
    private sealed record Settings(string Role,string Workspace,string Output,Uri Endpoint,string Server,int Clients,int Concurrency,int Capacity,double Duration,int Id,double Rate,double CancelAfter,bool ExpectOverload);
    private sealed record Start(DateTimeOffset Utc,double Duration);
    private sealed class Worker
    {
        public long Batches,Operations,Errors,Mismatches,ControlHits,Stale;
        public int SeenProbes;
        public readonly Histogram Latency=new(),Scheduled=new();
        public readonly Dictionary<string,long> FailureKinds=[];
    }
    private sealed record ClientReport(bool Passed,int Id,long Operations,long Errors,long Mismatches,long Dropped,long HttpRequests,long NegativeHits,long ControlHits,int SeenProbes,ulong FinalGeneration,CacheDiagnostics Before,CacheDiagnostics After,object Latency,object ScheduledLatency,object Memory,double ElapsedSeconds,Dictionary<string,long> Failures,bool SafetyPassed,bool RecoveryPassed,long PeakNegativeEntries,long PeakNegativeEstimatedBytes);
    private static Settings Parse(string[] args)
    {
        if(args.Length%2!=0)throw new ArgumentException("Use --name value pairs.");
        var values=new Dictionary<string,string>(StringComparer.Ordinal);for(var i=0;i<args.Length;i+=2)if(!values.TryAdd(args[i],args[i+1]))throw new ArgumentException("Duplicate argument.");
        string Get(string key,string fallback)=>values.Remove(key,out var value)?value:fallback;
        int Number(string key,int fallback)=>int.Parse(Get(key,fallback.ToString(System.Globalization.CultureInfo.InvariantCulture)),System.Globalization.CultureInfo.InvariantCulture);
        double Real(string key,double fallback)=>double.Parse(Get(key,fallback.ToString(System.Globalization.CultureInfo.InvariantCulture)),System.Globalization.CultureInfo.InvariantCulture);
        var workspace=Path.GetFullPath(Get("--workspace",Directory.GetCurrentDirectory()));
        var result=new Settings(Get("--role","controller"),workspace,Path.GetFullPath(Get("--output",Path.Combine(workspace,".local","negative-pressure-"+Guid.NewGuid().ToString("N")))),new Uri(Get("--url","http://127.0.0.1:17250/")),Path.GetFullPath(Get("--server",Path.Combine(workspace,"target","debug","dcs-cache-service.exe"))),Number("--clients",4),Number("--concurrency",4),Number("--capacity",100000),Real("--duration",125),Number("--id",0),Real("--rate",0),Real("--cancel-after",0),bool.Parse(Get("--expect-overload","false")));
        if(values.Count!=0||result.Role is not("client" or "controller")||result.Clients is <1 or >32||result.Concurrency is <1 or >64||result.Capacity is <1000 or >1000000||!double.IsFinite(result.Duration)||result.Duration<120||result.Duration>86400||!double.IsFinite(result.Rate)||result.Rate<0||result.Rate>50000||!double.IsFinite(result.CancelAfter)||result.CancelAfter<0||result.CancelAfter>86400||result.ExpectOverload&&result.Rate==0||result.Endpoint.Scheme!="http"||!result.Endpoint.IsLoopback||result.Endpoint.UserInfo.Length!=0||result.Endpoint.Query.Length!=0||result.Endpoint.Fragment.Length!=0||result.Endpoint.AbsolutePath!="/")throw new ArgumentException("Invalid pressure scenario configuration; use a fresh loopback test endpoint and duration>=120s.");
        return result;
    }
    public static async Task<int> RunAsync(string[] args)
    {
        Console.CancelKeyPress+=(_,e)=>{e.Cancel=true;Stop.Cancel();};
        try {var options=Parse(args);if(options.CancelAfter>0)Stop.CancelAfter(TimeSpan.FromSeconds(options.CancelAfter));ThreadPool.GetMinThreads(out var workers,out var io);ThreadPool.SetMinThreads(Math.Max(workers,options.Concurrency+4),io);return options.Role=="client"?await Client(options):await Controller(options);}
        catch(Exception ex){Console.Error.WriteLine("Pressure scenario failed: "+ex.GetType().Name);return 1;}
    }
    private static void Save(string path,object data)
    {
        var temporary=path+".tmp-"+Guid.NewGuid().ToString("N");File.WriteAllText(temporary,JsonSerializer.Serialize(data,Json));File.Move(temporary,path,true);
    }
    private static async Task WaitFor(Func<bool> condition,TimeSpan limit)
    {
        var watch=Stopwatch.StartNew();while(!condition()){if(watch.Elapsed>limit)throw new TimeoutException();await Task.Delay(25,Stop.Token);}
    }
    private static HttpClient Http(Uri endpoint,string? token,int connections=64)
    {
        var http=new HttpClient(new SocketsHttpHandler{AllowAutoRedirect=false,MaxConnectionsPerServer=connections,PooledConnectionLifetime=TimeSpan.FromMinutes(5)}){BaseAddress=endpoint,Timeout=TimeSpan.FromSeconds(10)};
        if(token is not null)http.DefaultRequestHeaders.Authorization=new AuthenticationHeaderValue("Bearer",token);return http;
    }
    private static async Task<JsonElement> Get(HttpClient http,string path)
    {
        using var response=await http.GetAsync(path);response.EnsureSuccessStatusCode();using var doc=JsonDocument.Parse(await response.Content.ReadAsByteArrayAsync());return doc.RootElement.Clone();
    }
    private static async Task<int> Client(Settings options)
    {
        using var delayed=new DelayedResponses(new SocketsHttpHandler{AllowAutoRedirect=false,MaxConnectionsPerServer=options.Concurrency+2,PooledConnectionLifetime=TimeSpan.FromMinutes(5)});
        using var http=new HttpClient(delayed){BaseAddress=options.Endpoint,Timeout=TimeSpan.FromSeconds(10)};
        if(Environment.GetEnvironmentVariable("DCS_READER_TOKEN") is string reader)http.DefaultRequestHeaders.Authorization=new AuthenticationHeaderValue("Bearer",reader);
        using var cache=new DcsCacheClient(http,options.Endpoint,TimeSpan.FromSeconds(10),new(){UseBinaryProtocol=true,EnableNegativeCache=true,NegativeCacheCapacityPerDataset=options.Capacity,GlobalNegativeCacheCapacity=checked(options.Capacity*3),NegativeCacheMaxEstimatedBytesPerDataset=256L*1024*1024,GlobalNegativeCacheMaxEstimatedBytes=768L*1024*1024,CataloguePollInterval=TimeSpan.FromMilliseconds(500)});
        await WaitFor(()=>cache.GetDiagnostics().Datasets[0].NegativeCachingEligible,TimeSpan.FromSeconds(15));
        // Fill real configured partitions, not a tiny warmed-key approximation.
        for(var pass=0;pass<3&&cache.GetDiagnostics().Datasets[0].NegativeEntries<options.Capacity;pass++){
            for(var offset=0;offset<options.Capacity;offset+=500){var batch=cache.CreateBatch();var handles=new List<LookupHandle<bool>>();for(var i=offset;i<Math.Min(offset+500,options.Capacity);i++)handles.Add(batch.WealthClients.Exists(Pool+i));await batch.SubmitAsync();if(handles.Any(h=>h.Value))throw new InvalidOperationException("Warmup oracle mismatch.");}
        }
        for(var offset=0;offset<1000;offset+=500){var batch=cache.CreateBatch();for(var i=offset;i<offset+500;i++)batch.PaymentFrequency.Exists(Control+i);await batch.SubmitAsync();}
        var before=cache.GetDiagnostics();if(before.Datasets[0].NegativeEntries!=options.Capacity||before.Datasets[2].NegativeEntries!=1000)throw new InvalidOperationException("Could not fill configured cache.");
        Save(Path.Combine(options.Output,$"ready-{options.Id}.json"),new{options.Id,Entries=before.Datasets[0].NegativeEntries,ControlEntries=before.Datasets[2].NegativeEntries});
        var startFile=Path.Combine(options.Output,"start.json");await WaitFor(()=>File.Exists(startFile),TimeSpan.FromMinutes(2));var start=JsonSerializer.Deserialize<Start>(await File.ReadAllTextAsync(startFile))!;
        while(DateTimeOffset.UtcNow<start.Utc)await Task.Delay(10,Stop.Token);
        var clock=Stopwatch.StartNew();delayed.Start();var stats=Enumerable.Range(0,options.Concurrency).Select(_=>new Worker()).ToArray();
        using var sampler=new ResourceSampler(null);using var sampling=new CancellationTokenSource();var monitor=sampler.MonitorAsync(sampling.Token);
        var timeline=new List<object>();bool resourcesBounded=true;long dropped=0;long peakEntries=before.NegativeEntryCount,peakEstimated=before.NegativeEstimatedBytes;
        using var snapshotsStop=new CancellationTokenSource();
        var snapshots=Task.Run(async()=>{try{var ticks=0;while(true){var d=cache.GetDiagnostics();resourcesBounded&=d.Datasets.All(dataset=>dataset.NegativeEntries<=options.Capacity);peakEntries=Math.Max(peakEntries,d.NegativeEntryCount);peakEstimated=Math.Max(peakEstimated,d.NegativeEstimatedBytes);var progress=new{Seconds=clock.Elapsed.TotalSeconds,Dropped=Interlocked.Read(ref dropped),d.NegativeEntryCount,d.NegativeEstimatedBytes,d.NegativeHits,d.NegativeInvalidations,d.NegativeAdmissionRejections,d.HttpLookupRequests,Generation=cache.LatestKnownGeneration(1),WealthEntries=d.Datasets[0].NegativeEntries,ControlEntries=d.Datasets[2].NegativeEntries};lock(timeline){if(timeline.Count<2048)timeline.Add(progress);}if(ticks++%10==0)Save(Path.Combine(options.Output,$"progress-{options.Id}.json"),progress);await Task.Delay(500,snapshotsStop.Token);}}catch(OperationCanceledException)when(snapshotsStop.IsCancellationRequested){}});
        var forcedErrors=0;
        var forced=Task.Run(async()=>{
            try{for(var phase=0;phase<3;phase++){
                var due=phase==0?19:phase==1?59:99;
                while(clock.Elapsed.TotalSeconds<due)await Task.Delay(5,Stop.Token);
                // Guaranteed uncached negative request for the real primary cache.
                // The transport holds its old result across publication.
                var result=await cache.WealthClients.ExistsDetailedAsync(6_000_000_000+phase,Stop.Token);
                if(result.Value)Interlocked.Increment(ref forcedErrors);
            }}catch(Exception){Interlocked.Increment(ref forcedErrors);}
        });
        async Task Batch(int slot,double scheduled)
        {
            var worker=stats[slot];var began=Stopwatch.GetTimestamp();var batch=cache.CreateBatch();var rows=new (long Key,uint Dataset,LookupHandle<bool> Handle)[64];
            var known=cache.LatestKnownGeneration(1);
            for(var i=0;i<rows.Length;i++){
                if(i<3){var key=Probe+i+1;rows[i]=(key,1,batch.WealthClients.Exists(key));}
                else if(i==3){var key=Control+Random.Shared.Next(1000);rows[i]=(key,3,batch.PaymentFrequency.Exists(key));}
                else{var key=Pool+Random.Shared.Next(options.Capacity);rows[i]=(key,1,batch.WealthClients.Exists(key));}
            }
            try{
                await batch.SubmitAsync(Stop.Token);worker.Batches++;
                foreach(var (key,dataset,handle) in rows){var r=handle.Result;var expected=dataset==1&&key>Probe&&key<=Probe+3&&r.Generation>=(ulong)(key-Probe+1);worker.Operations++;
                    if(r.Value!=expected||dataset==3&&r.Generation!=1||dataset==1&&r.Generation<known&&!r.IsStale)worker.Mismatches++;
                    if(r.IsStale)worker.Stale++;if(dataset==3&&r.Transport=="negative-cache")worker.ControlHits++;
                    if(expected&&r.Value)worker.SeenProbes|=1<<(int)(key-Probe-1);
                }
            }catch(Exception ex){worker.Errors++;var name=ex.GetType().Name;worker.FailureKinds[name]=worker.FailureKinds.GetValueOrDefault(name)+1;}
            finally{worker.Latency.Record(Stopwatch.GetElapsedTime(began).TotalMilliseconds);worker.Scheduled.Record(Math.Max(0,(clock.Elapsed.TotalSeconds-scheduled)*1000));}
        }
        if(options.Rate==0){
            await Task.WhenAll(Enumerable.Range(0,options.Concurrency).Select(slot=>Task.Run(async()=>{while(!Stop.IsCancellationRequested&&clock.Elapsed.TotalSeconds<start.Duration)await Batch(slot,clock.Elapsed.TotalSeconds);})));
        }else{
            var queue=System.Threading.Channels.Channel.CreateBounded<double>(new System.Threading.Channels.BoundedChannelOptions(options.Concurrency*4){SingleWriter=true,FullMode=System.Threading.Channels.BoundedChannelFullMode.Wait});
            var consumers=Enumerable.Range(0,options.Concurrency).Select(slot=>Task.Run(async()=>{await foreach(var due in queue.Reader.ReadAllAsync(Stop.Token))await Batch(slot,due);})).ToArray();
            var arrivals=checked((long)Math.Ceiling(options.Rate*start.Duration));
            for(long sequence=0;sequence<arrivals;sequence++){
                Stop.Token.ThrowIfCancellationRequested();
                var due=sequence/options.Rate;
                while(clock.Elapsed.TotalSeconds<due){Stop.Token.ThrowIfCancellationRequested();var remaining=due-clock.Elapsed.TotalSeconds;if(remaining>.002)await Task.Delay(Math.Max(1,(int)((remaining-.001)*1000)),Stop.Token);else await Task.Yield();}
                if(!queue.Writer.TryWrite(due))Interlocked.Increment(ref dropped);
            }
            queue.Writer.Complete();await Task.WhenAll(consumers);
        }
        await forced;
        // The bounded arrival queue is fully drained before low-rate recovery.
        var recoveryErrors=stats.Sum(s=>s.Errors);var recoveryMismatches=stats.Sum(s=>s.Mismatches);
        var recoveryStart=Stopwatch.StartNew();
        for(var sample=0;sample<100;sample++){await Batch(0,clock.Elapsed.TotalSeconds);await Task.Delay(10,Stop.Token);}
        var recoveryPassed=stats.Sum(s=>s.Errors)==recoveryErrors&&stats.Sum(s=>s.Mismatches)==recoveryMismatches&&recoveryStart.Elapsed<TimeSpan.FromSeconds(15);
        var elapsed=clock.Elapsed.TotalSeconds;snapshotsStop.Cancel();await snapshots;sampling.Cancel();await monitor;
        var histogram=new Histogram();var scheduledHistogram=new Histogram();foreach(var w in stats){histogram.Merge(w.Latency);scheduledHistogram.Merge(w.Scheduled);}
        var after=cache.GetDiagnostics();var seen=stats.Aggregate(0,(mask,s)=>mask|s.SeenProbes);var failures=new Dictionary<string,long>();foreach(var s in stats)foreach(var kv in s.FailureKinds)failures[kv.Key]=failures.GetValueOrDefault(kv.Key)+kv.Value;
        var safetyPassed=resourcesBounded&&forcedErrors==0&&delayed.Evidence.Length==6&&stats.Sum(s=>s.Errors)==0&&stats.Sum(s=>s.Mismatches)==0&&seen==7&&cache.LatestKnownGeneration(1)==4&&after.Datasets[2].Generation==1&&after.Datasets[2].NegativeEntries==1000&&stats.Sum(s=>s.ControlHits)>0&&after.NegativeHits>before.NegativeHits&&peakEntries<=checked(options.Capacity*3)&&peakEstimated<=768L*1024*1024;
        var passed=safetyPassed&&recoveryPassed&&(options.ExpectOverload?dropped>0:dropped==0);
        var report=new ClientReport(passed,options.Id,stats.Sum(s=>s.Operations),stats.Sum(s=>s.Errors)+forcedErrors,stats.Sum(s=>s.Mismatches),dropped,cache.RemoteRequestCount-before.HttpLookupRequests,after.NegativeHits-before.NegativeHits,stats.Sum(s=>s.ControlHits),seen,cache.LatestKnownGeneration(1),before,after,histogram.Summary(),scheduledHistogram.Summary(),sampler.Finish(elapsed),elapsed,failures,safetyPassed,recoveryPassed,peakEntries,peakEstimated);
        Save(Path.Combine(options.Output,$"client-{options.Id}.json"),new{Report=report,Timeline=timeline,DelayedResponses=delayed.Evidence,RateBatchesPerSecond=options.Rate,options.Concurrency,QueueCapacity=options.Rate>0?options.Concurrency*4:0,options.ExpectOverload,RecoverySamples=100,RecoverySeconds=recoveryStart.Elapsed.TotalSeconds,Note="Scheduled latency includes bounded queue time; no unbounded task backlog."});return passed?0:2;
    }
    private static async Task<int> Controller(Settings options)
    {
        if(Directory.Exists(options.Output))throw new ArgumentException("Output must be a new directory.");
        var portCheck=new TcpListener(IPAddress.Loopback,options.Endpoint.Port);try{portCheck.Start();}finally{portCheck.Stop();}
        Directory.CreateDirectory(options.Output);var data=Path.Combine(options.Output,"data");Directory.CreateDirectory(data);
        foreach(var name in new[]{"geo_locations.json","payment_frequency.json"})File.Copy(Path.Combine(options.Workspace,"data",name),Path.Combine(data,name));
        var wealth=Path.Combine(data,"wealth_clients.json");Save(wealth,Enumerable.Range(1,1000).Select(n=>(long)n));
        var token=Convert.ToHexString(RandomNumberGenerator.GetBytes(32));Process? server=null;var children=new List<Process>();var transfers=new List<Task>();
        ResourceSampler? sampler=null;CancellationTokenSource? sampling=null;Task? monitor=null;
        Save(Path.Combine(options.Output,"run.json"),new{State="starting",StartedUtc=DateTimeOffset.UtcNow,options.Clients,options.Concurrency,options.Capacity,options.Duration,options.Rate});
        async Task Drain(Process process,string prefix){await Task.WhenAll(Copy(process.StandardOutput,Path.Combine(options.Output,prefix+".log")),Copy(process.StandardError,Path.Combine(options.Output,prefix+".err.log")));}
        static async Task Copy(StreamReader input,string output){await using var file=new FileStream(output,FileMode.CreateNew,FileAccess.Write,FileShare.ReadWrite|FileShare.Delete);await input.BaseStream.CopyToAsync(file);}
        try{
            var info=new ProcessStartInfo(options.Server){WorkingDirectory=options.Workspace,UseShellExecute=false,CreateNoWindow=true,RedirectStandardOutput=true,RedirectStandardError=true};
            foreach(var name in info.Environment.Keys.Where(k=>k.StartsWith("DCS_",StringComparison.Ordinal)).ToArray())info.Environment.Remove(name);
            info.Environment["DCS_ADMIN_TOKEN"]=token;
            foreach(var arg in new[]{"--listen",$"127.0.0.1:{options.Endpoint.Port}","--data-dir",data,"--snapshot-root",Path.Combine(options.Output,"snapshots"),"--refresh-seconds","0"})info.ArgumentList.Add(arg);
            server=Process.Start(info)??throw new InvalidOperationException();transfers.Add(Drain(server,"server"));
            Save(Path.Combine(options.Output,"ownership.json"),new{ServerProcessId=server.Id,ClientProcessIds=Array.Empty<int>()});
            using var http=Http(options.Endpoint,token);var ready=false;
            for(var attempt=0;attempt<100;attempt++){if(server.HasExited)throw new InvalidOperationException("Server exited.");try{var status=await Get(http,"health/ready");if(status.GetProperty("generation").GetUInt64()==1){ready=true;break;}}catch(HttpRequestException){}await Task.Delay(100);}
            if(!ready)throw new TimeoutException();
            var assembly=Assembly.GetExecutingAssembly().Location;
            for(var id=0;id<options.Clients;id++){
                var child=new ProcessStartInfo("dotnet"){WorkingDirectory=options.Workspace,UseShellExecute=false,CreateNoWindow=true,RedirectStandardOutput=true,RedirectStandardError=true};child.Environment["DCS_READER_TOKEN"]=token;
                foreach(var name in child.Environment.Keys.Where(k=>k.StartsWith("DCS_",StringComparison.Ordinal)&&k!="DCS_READER_TOKEN").ToArray())child.Environment.Remove(name);
                foreach(var arg in new[]{assembly,"--role","client","--workspace",options.Workspace,"--output",options.Output,"--url",options.Endpoint.AbsoluteUri,"--id",id.ToString(),"--capacity",options.Capacity.ToString(),"--concurrency",options.Concurrency.ToString(),"--duration",options.Duration.ToString(System.Globalization.CultureInfo.InvariantCulture),"--rate",options.Rate.ToString(System.Globalization.CultureInfo.InvariantCulture),"--expect-overload",options.ExpectOverload.ToString()})child.ArgumentList.Add(arg);
                var process=Process.Start(child)??throw new InvalidOperationException();children.Add(process);transfers.Add(Drain(process,"process-"+id));
                Save(Path.Combine(options.Output,"ownership.json"),new{ServerProcessId=server.Id,ClientProcessIds=children.Select(p=>p.Id).ToArray()});
            }
            await WaitFor(()=>{if(children.Any(p=>p.HasExited))throw new InvalidOperationException("Client warmup failed.");return Enumerable.Range(0,options.Clients).All(id=>File.Exists(Path.Combine(options.Output,$"ready-{id}.json")));},TimeSpan.FromMinutes(2));
            sampler=new ResourceSampler(server.Id);sampling=new CancellationTokenSource();monitor=sampler.MonitorAsync(sampling.Token);
            var start=new Start(DateTimeOffset.UtcNow.AddMilliseconds(500),options.Duration);Save(Path.Combine(options.Output,"start.json"),start);while(DateTimeOffset.UtcNow<start.Utc)await Task.Delay(10);
            var clock=Stopwatch.StartNew();var publications=new List<object>();var admin=new DcsAdminClient(http,options.Endpoint,token);
            Save(Path.Combine(options.Output,"run.json"),new{State="running",StartedUtc=start.Utc,options.Clients,options.Concurrency,options.Capacity,options.Duration,options.Rate,ServerProcessId=server.Id,ClientProcessIds=children.Select(p=>p.Id).ToArray()});
            for(var phase=1;phase<=3;phase++){
                var target=phase==1?20:phase==2?60:100;
                while(clock.Elapsed.TotalSeconds<target)await Task.Delay(25,Stop.Token);
                Save(wealth,Enumerable.Range(1,1000).Select(n=>(long)n).Concat(Enumerable.Range(1,phase).Select(n=>Probe+n)));
                var intent=await admin.ReloadAsync(1,"pressure-generation-"+phase,Stop.Token);var operation=Guid.Parse(intent.GetProperty("operation_id").GetString()!);
                var active=await admin.WaitForActiveAsync(operation,TimeSpan.FromSeconds(15),Stop.Token);
                var actual=active.TryGetProperty("active_generation",out var g)?g.GetUInt64():active.GetProperty("generation").GetUInt64();
                if(actual!=(ulong)phase+1)throw new InvalidOperationException("Unexpected publication generation.");
                publications.Add(new{Phase=phase,RequestedAtSeconds=target,ActiveAtSeconds=clock.Elapsed.TotalSeconds,Generation=actual});
                Save(Path.Combine(options.Output,"publications.json"),publications);Console.WriteLine($"Generation {actual} active at {clock.Elapsed.TotalSeconds:F2}s");
            }
            using var completion=CancellationTokenSource.CreateLinkedTokenSource(Stop.Token);completion.CancelAfter(TimeSpan.FromSeconds(Math.Max(1,options.Duration+30-clock.Elapsed.TotalSeconds)));await Task.WhenAll(children.Select(p=>p.WaitForExitAsync(completion.Token)));
            sampling.Cancel();await monitor;
            var reports=new List<ClientReport>();for(var id=0;id<children.Count;id++){using var doc=JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(options.Output,$"client-{id}.json")));reports.Add(doc.RootElement.GetProperty("Report").Deserialize<ClientReport>()!);}
            var passed=reports.All(r=>r.Passed)&&children.All(p=>p.ExitCode==0);
            Save(Path.Combine(options.Output,"result.json"),new{Passed=passed,Scenario="three-generation-large-negative-cache",options.Clients,options.Concurrency,options.Capacity,options.Duration,RateBatchesPerSecondPerClient=options.Rate,options.ExpectOverload,SafetyPassed=reports.All(r=>r.SafetyPassed),RecoveryPassed=reports.All(r=>r.RecoveryPassed),TotalValidatedOperations=reports.Sum(r=>r.Operations),TotalMismatches=reports.Sum(r=>r.Mismatches),TotalErrors=reports.Sum(r=>r.Errors),TotalDropped=reports.Sum(r=>r.Dropped),TotalNegativeHits=reports.Sum(r=>r.NegativeHits),TotalHttpRequests=reports.Sum(r=>r.HttpRequests),Publications=publications,Memory=sampler.Finish(clock.Elapsed.TotalSeconds),ServerSha256=Convert.ToHexString(SHA256.HashData(File.ReadAllBytes(options.Server))),SdkSha256=Convert.ToHexString(SHA256.HashData(File.ReadAllBytes(typeof(DcsCacheClient).Assembly.Location))),Note="Fresh synthetic file fixture; exact-generation truth oracle; independent processes; stored-entry budgets are estimated and exclude transient CLR allocations. This is not a full-volume SQL extraction or a soak."});
            Console.WriteLine($"{(passed?"PASS":"FAIL")}: {options.Output}");return passed?0:2;
        }catch(Exception ex){Save(Path.Combine(options.Output,"result.json"),new{Passed=false,Interrupted=ex is OperationCanceledException,FailureKind=ex.GetType().Name,Note="Incomplete scenario is not acceptance; preserve partial publications and progress evidence."});throw;}
        finally{
            sampling?.Cancel();if(monitor is not null)await monitor;sampler?.Dispose();sampling?.Dispose();
            var owned=children.Append(server).Where(p=>p is not null).Cast<Process>().ToArray();
            try{
                foreach(var process in owned){if(!process.HasExited){try{process.Kill(true);}catch(InvalidOperationException)when(process.HasExited){}await process.WaitForExitAsync();}}
                await Task.WhenAll(transfers);
                Save(Path.Combine(options.Output,"cleanup.json"),new{Completed=true,AllOwnedProcessesExited=owned.All(p=>p.HasExited),Utc=DateTimeOffset.UtcNow});
            }catch(Exception ex){Save(Path.Combine(options.Output,"result.json"),new{Passed=false,FailureKind="cleanup-"+ex.GetType().Name,Note="Owned process/log cleanup failed; inspect ownership.json before resuming."});throw;}
            finally{foreach(var process in owned)process.Dispose();}
        }
    }
}
