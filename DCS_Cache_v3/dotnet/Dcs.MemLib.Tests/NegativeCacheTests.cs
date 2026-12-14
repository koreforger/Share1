using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using Dcs.MemLib;

internal static class NegativeCacheTests
{
    private static void Check(bool condition,string message){if(!condition)throw new Exception(message);}
    private static async Task Until(Func<bool> condition)
    {
        using var limit=new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while(!condition())await Task.Delay(5,limit.Token);
    }
    internal static void Register(Action<string,Func<Task>> test)
    {
        test("opt-in negative metrics expose admission hit eviction and invalidation without keys",async()=>{
            var values=new System.Collections.Concurrent.ConcurrentDictionary<string,long>();using var listener=new System.Diagnostics.Metrics.MeterListener();
            listener.InstrumentPublished=(instrument,l)=>{if(instrument.Meter.Name=="Dcs.MemLib")l.EnableMeasurementEvents(instrument);};
            listener.SetMeasurementEventCallback<long>((instrument,value,tags,_)=>{
                if(instrument.Name.StartsWith("dcs.client.negative.",StringComparison.Ordinal))Check(tags.Length==0,"Negative metric labels cannot contain keys or identities.");
                values.AddOrUpdate(instrument.Name,value,(_,old)=>old+value);
            });listener.Start();
            using var fixture=new Fixture();using var http=new HttpClient(fixture);
            using var client=new DcsCacheClient(http,new Uri("http://localhost/"),options:new(){EnableTelemetry=true,EnableNegativeCache=true,NegativeCacheCapacityPerDataset=1,CataloguePollInterval=TimeSpan.FromMilliseconds(15)});
            await Until(()=>client.GetDiagnostics().Datasets[0].NegativeCachingEligible);
            await client.WealthClients.ExistsAsync(10);await client.WealthClients.ExistsAsync(10);
            await client.WealthClients.ExistsAsync(20);
            fixture.Generation=2;await Until(()=>client.LatestKnownGeneration(1)==2);
            Check(values.GetValueOrDefault("dcs.client.negative.admissions")>=2,"Expected admissions.");
            Check(values.GetValueOrDefault("dcs.client.negative.hits")>=1,"Expected a negative hit.");
            Check(values.GetValueOrDefault("dcs.client.negative.evictions")>=1,"Expected capacity eviction.");
            Check(values.GetValueOrDefault("dcs.client.negative.invalidations")>=1,"Expected generation invalidation.");
        });
        test("generation reconciliation shares the original execution deadline",async()=>{
            using var fixture=new Fixture();using var http=new HttpClient(fixture);
            using var client=new DcsCacheClient(http,new Uri("http://localhost/"),TimeSpan.FromMilliseconds(350),new(){EnableNegativeCache=true,CataloguePollInterval=TimeSpan.FromDays(1)});
            await Until(()=>client.GetDiagnostics().Datasets[0].NegativeCachingEligible);
            await client.WealthClients.ExistsAsync(10);var sends=0;
            fixture.OnLookup=async(_,ct)=>{if(Interlocked.Increment(ref sends)==1){await Task.Delay(250,ct);return Fixture.Lookup(true,2);}await Task.Delay(Timeout.Infinite,ct);return Fixture.Lookup(true,2);};
            var batch=client.CreateBatch();batch.WealthClients.Exists(10);batch.WealthClients.Exists(20);
            var clock=System.Diagnostics.Stopwatch.StartNew();var timedOut=false;
            try{await batch.SubmitAsync();}catch(DcsTransportException){timedOut=true;}
            Check(timedOut&&sends==2&&clock.Elapsed<TimeSpan.FromMilliseconds(500),"Reconciliation must not receive a fresh350ms after the first250ms send.");
        });
        test("disposing the client cancels its independent metadata request",async()=>{
            using var fixture=new Fixture();using var http=new HttpClient(fixture);
            var entered=new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);var canceled=new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            fixture.OnCatalogue=async(_,ct)=>{entered.SetResult();try{await Task.Delay(Timeout.Infinite,ct);throw new Exception("Unexpected completion.");}catch(OperationCanceledException){canceled.TrySetResult();throw;}};
            var client=fixture.Client(http,new ManualClock());await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));client.Dispose();await canceled.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Check(client.GetDiagnostics().NegativeEntryCount==0,"Disposed cache must release its budget.");
            var rejected=false;try{await client.WealthClients.ExistsAsync(1);}catch(ObjectDisposedException){rejected=true;}Check(rejected,"Disposed client must reject new lookups.");
        });
        test("cancelled in-flight negative lookup does not admit an absence",async()=>{
            using var fixture=new Fixture();using var http=new HttpClient(fixture);using var client=fixture.Client(http,new ManualClock());
            await Until(()=>client.GetDiagnostics().Datasets[0].NegativeCachingEligible);
            var entered=new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            fixture.OnLookup=async(_,ct)=>{entered.TrySetResult();await Task.Delay(Timeout.Infinite,ct);return Fixture.Lookup(false,1);};
            using var cancel=new CancellationTokenSource();var pending=client.WealthClients.ExistsAsync(10,cancel.Token);await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));cancel.Cancel();
            var cancelled=false;try{await pending;}catch(OperationCanceledException){cancelled=true;}
            Check(cancelled&&client.GetDiagnostics().NegativeEntryCount==0,"Cancellation must not be converted into cached NotFound.");
            fixture.OnLookup=(_,_)=>Task.FromResult(Fixture.Lookup(true,1));Check(await client.WealthClients.ExistsAsync(10),"A later valid result must not be hidden by cancellation.");
        });
        test("advancing wealth generation preserves the unchanged payment partition",async()=>{
            using var fixture=new Fixture{IncludePayment=true};using var http=new HttpClient(fixture);using var client=fixture.Client(http,new ManualClock());
            fixture.OnLookup=async(request,ct)=>{using var body=JsonDocument.Parse(await request.Content!.ReadAsStringAsync(ct));var op=body.RootElement.GetProperty("operations")[0].GetProperty("operation").GetString();return op=="payment_frequency_exists"?Fixture.Lookup(false,1,3):Fixture.Lookup(fixture.Generation>=2,fixture.Generation);};
            await Until(()=>client.GetDiagnostics().Datasets[0].NegativeCachingEligible&&client.GetDiagnostics().Datasets[2].NegativeCachingEligible);
            await client.WealthClients.ExistsAsync(10);await client.PaymentFrequency.ExistsAsync(20);fixture.Generation=2;
            await Until(()=>client.LatestKnownGeneration(1)==2&&client.GetDiagnostics().Datasets[2].NegativeEntries==1);
            var before=fixture.Lookups;Check(!await client.PaymentFrequency.ExistsAsync(20)&&fixture.Lookups==before,"Unchanged dataset must retain its cached miss.");
            Check(client.GetDiagnostics().Datasets[2].Generation==1&&await client.WealthClients.ExistsAsync(10),"Only the changed dataset advances.");
        });
        foreach(var advances in new[]{false,true})
        test(advances?"generation swap during a cached hit cannot return a retired absence":"same-generation metadata refresh during a hit preserves the cached partition",async()=>{
            using var fixture=new Fixture{IncludePayment=true};using var http=new HttpClient(fixture);var clock=new ManualClock();using var client=fixture.Client(http,clock);
            fixture.OnLookup=(_,_)=>Task.FromResult(Fixture.Lookup(fixture.Generation==2,fixture.Generation,3));
            await Until(()=>client.GetDiagnostics().Datasets[2].NegativeCachingEligible);
            await client.PaymentFrequency.ExistsAsync(20);
            await Until(()=>client.GetDiagnostics().Datasets[2].NegativeEntries==1);
            var catalogueEntered=new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseCatalogue=new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            fixture.OnCatalogue=async(_,ct)=>{catalogueEntered.TrySetResult();await releaseCatalogue.Task.WaitAsync(ct);return Fixture.Json(JsonSerializer.Serialize(new{cluster_id="test-cluster",verified=true,verification_age_ms=17,datasets=new[]{new{dataset_id=1,schema_version=1,generation=1},new{dataset_id=3,schema_version=1,generation=advances?2:1}}}));};
            await catalogueEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var hitPaused=new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);using var resume=new ManualResetEventSlim();
            var readerThread=0;var reads=0;var before=fixture.Lookups;
            clock.OnTimestamp=()=>{if(Environment.CurrentManagedThreadId==Volatile.Read(ref readerThread)&&Interlocked.Increment(ref reads)==2){hitPaused.TrySetResult();if(!resume.Wait(TimeSpan.FromSeconds(5)))throw new Exception("Hit interleaving timed out.");}};
            var read=Task.Run(async()=>{Volatile.Write(ref readerThread,Environment.CurrentManagedThreadId);return await client.PaymentFrequency.ExistsDetailedAsync(20);});
            try{
                await hitPaused.Task.WaitAsync(TimeSpan.FromSeconds(5));if(advances)fixture.Generation=2;releaseCatalogue.TrySetResult();
                await Until(()=>client.GetDiagnostics().Datasets[2].MetadataAgeMs==17);
            }finally{resume.Set();clock.OnTimestamp=null;releaseCatalogue.TrySetResult();}
            var result=await read.WaitAsync(TimeSpan.FromSeconds(5));
            if(advances)Check(result.Value&&result.Generation==2&&fixture.Lookups==before+1,"A retired cached absence must be replaced with the new generation's actual result.");
            else Check(!result.Value&&fixture.Lookups==before&&result.Transport=="negative-cache","A same-generation metadata publication must not turn an admitted cache hit into HTTP.");
        });
        foreach(var advances in new[]{false,true})
        test(advances?"generation swap during negative admission rejects the retired result":"same-generation metadata refresh during admission retains the valid miss",async()=>{
            using var fixture=new Fixture{IncludePayment=true};using var http=new HttpClient(fixture);var clock=new ManualClock();
            using var cache=new NegativeCache(http,new Uri("http://localhost/"),new(){EnableNegativeCache=true,NegativeCacheClock=clock,CataloguePollInterval=TimeSpan.FromMilliseconds(15)},_=>{});
            await Until(()=>cache.Diagnostics()[2].NegativeCachingEligible);
            var catalogueEntered=new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);var releaseCatalogue=new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            fixture.OnCatalogue=async(_,ct)=>{catalogueEntered.TrySetResult();await releaseCatalogue.Task.WaitAsync(ct);return Fixture.Json(JsonSerializer.Serialize(new{cluster_id="test-cluster",verified=true,verification_age_ms=17,datasets=new[]{new{dataset_id=1,schema_version=1,generation=1},new{dataset_id=3,schema_version=1,generation=advances?2:1}}}));};
            await catalogueEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var admissionPaused=new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);using var resume=new ManualResetEventSlim();var readerThread=0;
            clock.OnTimestamp=()=>{if(Environment.CurrentManagedThreadId==Volatile.Read(ref readerThread)){admissionPaused.TrySetResult();if(!resume.Wait(TimeSpan.FromSeconds(5)))throw new Exception("Admission interleaving timed out.");}};
            var operation=new PaymentFrequencyExistsOperation(20);
            var admission=Task.Run(()=>{Volatile.Write(ref readerThread,Environment.CurrentManagedThreadId);cache.Observe(operation,new(){DatasetId=3,Generation=1,Status=LookupStatus.NotFound,FreshnessUnknown=false},"");});
            try{await admissionPaused.Task.WaitAsync(TimeSpan.FromSeconds(5));releaseCatalogue.TrySetResult();await Until(()=>cache.Diagnostics()[2].MetadataAgeMs==17);}
            finally{resume.Set();clock.OnTimestamp=null;releaseCatalogue.TrySetResult();}
            await admission.WaitAsync(TimeSpan.FromSeconds(5));
            Check(cache.EntryCount==(advances?0:1),"Admission must follow immutable generation/store identity rather than the replaced metadata envelope.");
            Check(cache.TryGet(operation,out _)==!advances,"A retired response must never become a cached absence in the new generation.");
        });
        test("LRU eviction retains a recently read miss instead of the oldest access",async()=>{
            using var fixture=new Fixture();using var http=new HttpClient(fixture);
            using var client=new DcsCacheClient(http,new Uri("http://localhost/"),options:new(){EnableNegativeCache=true,NegativeCacheCapacityPerDataset=2,CataloguePollInterval=TimeSpan.FromDays(1)});
            await Until(()=>client.GetDiagnostics().Datasets[0].NegativeCachingEligible);
            await client.WealthClients.ExistsAsync(1);await client.WealthClients.ExistsAsync(2);
            var before=fixture.Lookups;await client.WealthClients.ExistsAsync(1);Check(fixture.Lookups==before,"Reading a cached miss must not request HTTP.");
            await client.WealthClients.ExistsAsync(3);before=fixture.Lookups;
            await client.WealthClients.ExistsAsync(1);Check(fixture.Lookups==before,"Most recently used entry must survive.");
            await client.WealthClients.ExistsAsync(2);Check(fixture.Lookups==before+1,"Least recently used entry must have been evicted.");
        });
        test("per-dataset policies are copied and override capacity and TTL",async()=>{
            using var fixture=new Fixture();using var http=new HttpClient(fixture);var clock=new ManualClock();
            var policies=new Dictionary<uint,NegativeCacheDatasetPolicy>{{1,new(){Capacity=1,Ttl=TimeSpan.FromMinutes(1),MaxMetadataAge=TimeSpan.FromHours(1)}}};
            using var client=new DcsCacheClient(http,new Uri("http://localhost/"),options:new(){EnableNegativeCache=true,NegativeCacheClock=clock,NegativeCachePolicies=policies,CataloguePollInterval=TimeSpan.FromDays(1)});
            policies[1]=new(){Capacity=100,Ttl=TimeSpan.FromDays(1)};
            await Until(()=>client.GetDiagnostics().Datasets[0].NegativeCachingEligible);
            await client.WealthClients.ExistsAsync(1);await client.WealthClients.ExistsAsync(2);
            Check(client.GetDiagnostics().NegativeEntryCount==1,"Capacity override must be snapshotted at construction.");
            var before=fixture.Lookups;clock.Advance(TimeSpan.FromMinutes(1));await client.WealthClients.ExistsAsync(2);
            Check(fixture.Lookups==before+1,"Dataset TTL must override the common TTL.");
        });
        test("global estimated byte budget bounds retained misses under admission pressure",async()=>{
            using var fixture=new Fixture();using var http=new HttpClient(fixture);
            using var client=new DcsCacheClient(http,new Uri("http://localhost/"),options:new(){EnableNegativeCache=true,GlobalNegativeCacheMaxEstimatedBytes=512,CataloguePollInterval=TimeSpan.FromDays(1)});
            await Until(()=>client.GetDiagnostics().Datasets[0].NegativeCachingEligible);
            for(var i=0;i<100;i++){
                await client.WealthClients.ExistsAsync(i);var d=client.GetDiagnostics();
                Check(d.NegativeEstimatedBytes<=512&&d.NegativeEntryCount<=2,"Retained cache exceeded byte budget.");
            }
            Check(client.GetDiagnostics().NegativeEvictions>0,"Pressure must evict old entries rather than grow without bound.");
            client.Dispose();Check(client.GetDiagnostics().NegativeEntryCount==0&&client.GetDiagnostics().NegativeEstimatedBytes==0,"Disposal must release the retained budget.");
        });
        test("three generation replacements release old retained entries and preserve high water",async()=>{
            using var fixture=new Fixture();using var http=new HttpClient(fixture);
            var updates=System.Threading.Channels.Channel.CreateUnbounded<int>();
            fixture.OnCatalogue=async(_,ct)=>{var generation=await updates.Reader.ReadAsync(ct);return Fixture.Json(JsonSerializer.Serialize(new{cluster_id="test-cluster",verified=true,verification_age_ms=0,datasets=new[]{new{dataset_id=1,schema_version=1,generation}}}));};
            fixture.OnLookup=(_,_)=>Task.FromResult(Fixture.Lookup(false,fixture.Generation));
            updates.Writer.TryWrite(1);
            using var client=fixture.Client(http,new ManualClock());
            for(var generation=1;generation<=3;generation++){
                await Until(()=>client.LatestKnownGeneration(1)==(ulong)generation&&client.GetDiagnostics().Datasets[0].NegativeCachingEligible);
                for(var i=0;i<1000;i++)await client.WealthClients.ExistsAsync(i);
                Check(client.GetDiagnostics().NegativeEntryCount==1000,"Expected populated partition before invalidation.");
                fixture.Generation=generation+1;
                updates.Writer.TryWrite(generation+1);
                await Until(()=>client.LatestKnownGeneration(1)==(ulong)(generation+1)&&client.GetDiagnostics().NegativeEntryCount==0);
                Check(client.GetDiagnostics().NegativeEstimatedBytes==0,"Retired entries must not retain budget across generations.");
            }
            Check(client.LatestKnownGeneration(1)==4&&client.GetDiagnostics().NegativeInvalidations>=3,"All generation advances must remain visible.");
        });
        test("per-dataset policy rejects unknown IDs and invalid resource limits",()=>{
            using var fixture=new Fixture();using var http=new HttpClient(fixture);var rejected=0;
            foreach(var policy in new[]{new DcsCacheOptions{NegativeCachePolicies=new Dictionary<uint,NegativeCacheDatasetPolicy>{{4,new()}}},new DcsCacheOptions{GlobalNegativeCacheMaxEstimatedBytes=1},new DcsCacheOptions{NegativeCachePolicies=new Dictionary<uint,NegativeCacheDatasetPolicy>{{1,new(){Ttl=TimeSpan.Zero}}}}}){
                try{using var invalid=new DcsCacheClient(http,new Uri("http://localhost/"),options:policy);}catch(ArgumentOutOfRangeException){rejected++;}
            }
            Check(rejected==3,"Invalid policies must fail synchronously, not in a background worker.");return Task.CompletedTask;
        });
        test("negative TTL is absolute and hits cannot extend it",async()=>{
            using var fixture=new Fixture();using var http=new HttpClient(fixture);
            var clock=new ManualClock();using var client=fixture.Client(http,clock,poll:TimeSpan.FromDays(1),metadataAge:TimeSpan.FromHours(1));
            await Until(()=>client.GetDiagnostics().Datasets[0].NegativeCachingEligible);
            Check(!await client.WealthClients.ExistsAsync(10),"Expected initial miss.");var before=fixture.Lookups;
            clock.Advance(TimeSpan.FromMinutes(4));Check(!await client.WealthClients.ExistsAsync(10)&&fixture.Lookups==before,"Expected cached miss before TTL.");
            clock.Advance(TimeSpan.FromMinutes(1));Check(!await client.WealthClients.ExistsAsync(10)&&fixture.Lookups==before+1,"An absolute TTL must expire even after a hit.");
        });
        test("metadata age expires using elapsed time and bypasses negative reads and admission",async()=>{
            using var fixture=new Fixture();using var http=new HttpClient(fixture);var clock=new ManualClock();
            using var client=fixture.Client(http,clock,poll:TimeSpan.FromDays(1));
            await Until(()=>client.GetDiagnostics().Datasets[0].NegativeCachingEligible);
            await client.WealthClients.ExistsAsync(10);var before=fixture.Lookups;
            clock.Advance(TimeSpan.FromSeconds(31));
            Check(!client.GetDiagnostics().Datasets[0].NegativeCachingEligible,"Expired metadata must disable eligibility.");
            await client.WealthClients.ExistsAsync(10);await client.WealthClients.ExistsAsync(20);
            Check(fixture.Lookups==before+2,"Expired metadata must bypass cached misses.");
            Check(client.GetDiagnostics().Datasets[0].NegativeEntries==1,"An unverified miss cannot be admitted.");
        });
        test("all-negative traffic still discovers a new generation without lookup traffic",async()=>{
            using var fixture=new Fixture();using var http=new HttpClient(fixture);using var client=fixture.Client(http,new ManualClock());
            await Until(()=>client.GetDiagnostics().Datasets[0].NegativeCachingEligible);
            await client.WealthClients.ExistsAsync(10);var before=fixture.Lookups;
            Check(!await client.WealthClients.ExistsAsync(10)&&fixture.Lookups==before,"Expected negative hit.");
            fixture.Generation=2;
            await Until(()=>client.LatestKnownGeneration(1)==2&&client.GetDiagnostics().Datasets[0].NegativeCachingEligible);
            Check(fixture.Lookups==before,"Metadata discovery must not require a business lookup.");
            Check(await client.WealthClients.ExistsAsync(10),"Previously absent data must be visible after invalidation.");
            Check(fixture.Lookups==before+1,"The first lookup after invalidation must reach the service.");
        });
        test("late old negative result cannot repopulate the new partition",async()=>{
            using var fixture=new Fixture();using var http=new HttpClient(fixture);using var client=fixture.Client(http,new ManualClock());
            var entered=new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release=new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            fixture.OnLookup=async(_,ct)=>{entered.TrySetResult();await release.Task.WaitAsync(ct);return Fixture.Lookup(false,1);};
            await Until(()=>client.GetDiagnostics().Datasets[0].NegativeCachingEligible);
            var pending=client.WealthClients.ExistsDetailedAsync(10);
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));fixture.Generation=2;
            await Until(()=>client.LatestKnownGeneration(1)==2&&client.GetDiagnostics().Datasets[0].NegativeCachingEligible);
            release.SetResult();var old=await pending;
            Check(!old.Value&&old.IsStale&&old.Generation==1,"Old in-flight data must be explicitly stale.");
            Check(client.GetDiagnostics().Datasets[0].NegativeEntries==0,"Old response must not enter current partition.");
            fixture.OnLookup=null;Check(await client.WealthClients.ExistsAsync(10),"A late old miss must not hide new data.");
        });
        test("lower catalogue cannot freshen a higher generation or lower its high-water mark",async()=>{
            using var fixture=new Fixture{Generation=2};using var http=new HttpClient(fixture);var clock=new ManualClock();
            using var client=fixture.Client(http,clock);
            await Until(()=>client.GetDiagnostics().Datasets[0].NegativeCachingEligible);
            fixture.Generation=1;var calls=fixture.Catalogues;clock.Advance(TimeSpan.FromSeconds(31));
            await Until(()=>fixture.Catalogues>=calls+2);
            Check(client.LatestKnownGeneration(1)==2,"Catalogue rollback cannot lower generation knowledge.");
            Check(!client.GetDiagnostics().Datasets[0].NegativeCachingEligible,"An older catalogue cannot refresh newer metadata.");
        });
        test("security-scope change rejects admission of a late response from the old caller",async()=>{
            using var fixture=new Fixture();using var http=new HttpClient(fixture);http.DefaultRequestHeaders.Authorization=new AuthenticationHeaderValue("Bearer","caller-a");
            using var client=fixture.Client(http,new ManualClock());
            var entered=new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);var release=new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            fixture.OnLookup=async(_,ct)=>{entered.TrySetResult();await release.Task.WaitAsync(ct);return Fixture.Lookup(false,1);};
            await Until(()=>client.GetDiagnostics().Datasets[0].NegativeCachingEligible);
            var pending=client.WealthClients.ExistsAsync(10);await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            http.DefaultRequestHeaders.Authorization=new AuthenticationHeaderValue("Bearer","caller-b");
            var polls=fixture.Catalogues;await Until(()=>fixture.Catalogues>=polls+2&&client.GetDiagnostics().Datasets[0].NegativeCachingEligible);
            release.SetResult();await pending;
            Check(client.GetDiagnostics().Datasets[0].NegativeEntries==0,"Old caller's miss cannot enter the new caller's partition.");
            fixture.OnLookup=(_,_)=>Task.FromResult(Fixture.Lookup(true,1));
            Check(await client.WealthClients.ExistsAsync(10),"New scope must perform its own lookup.");
        });
        test("newer result in a mixed batch reconciles an earlier cached miss",async()=>{
            using var fixture=new Fixture();using var http=new HttpClient(fixture);using var client=fixture.Client(http,new ManualClock(),poll:TimeSpan.FromDays(1));
            await Until(()=>client.GetDiagnostics().Datasets[0].NegativeCachingEligible);
            await client.WealthClients.ExistsAsync(10);var before=fixture.Lookups;
            fixture.OnLookup=(_,_)=>Task.FromResult(Fixture.Lookup(true,2));
            var batch=client.CreateBatch();var cached=batch.WealthClients.Exists(10);var fresh=batch.WealthClients.Exists(20);
            await batch.SubmitAsync();
            Check(cached.Value&&fresh.Value&&cached.Result.Generation==2&&fresh.Result.Generation==2,"A newer response must reconcile the cached older miss.");
            Check(fixture.Lookups==before+2,"One ordinary send plus one bounded reconciliation is expected.");
        });
        test("unverified stale and technical failures are never negative-cache entries",async()=>{
            using var fixture=new Fixture();using var http=new HttpClient(fixture);using var client=fixture.Client(http,new ManualClock(),poll:TimeSpan.FromDays(1));
            await Until(()=>client.GetDiagnostics().Datasets[0].NegativeCachingEligible);
            foreach(var flags in new[]{"\"freshness_unknown\":true","\"freshness_unknown\":false,\"stale\":true"}){
                fixture.OnLookup=(_,_)=>Task.FromResult(Fixture.Json("{\"results\":[{\"dataset_id\":1,\"generation\":1,\"status\":\"not_found\",\"value\":null,\"error\":null,"+flags+"}]}"));
                await client.WealthClients.ExistsAsync(10);
            }
            fixture.OnLookup=(_,_)=>Task.FromResult(Fixture.Json("{\"results\":[{\"dataset_id\":1,\"generation\":0,\"status\":\"not_authorised\",\"value\":null,\"error\":\"denied\"}]}"));
            var denied=await client.WealthClients.ExistsDetailedAsync(10);
            Check(denied.Status==LookupStatus.NotAuthorised&&client.GetDiagnostics().Datasets[0].NegativeEntries==0,"Failures cannot be cached as absence.");
        });
    }
    private sealed class ManualClock:TimeProvider
    {
        private long _milliseconds=1000;
        public override long TimestampFrequency=>1000;
        public Action? OnTimestamp;
        public override long GetTimestamp(){OnTimestamp?.Invoke();return Interlocked.Read(ref _milliseconds);}
        public void Advance(TimeSpan duration)=>Interlocked.Add(ref _milliseconds,checked((long)duration.TotalMilliseconds));
    }
    private sealed class Fixture:HttpMessageHandler
    {
        private int _generation=1,_lookups,_catalogues;
        public int Generation{get=>Volatile.Read(ref _generation);set=>Volatile.Write(ref _generation,value);}
        public int Lookups=>Volatile.Read(ref _lookups);
        public int Catalogues=>Volatile.Read(ref _catalogues);
        public bool IncludePayment;
        public Func<HttpRequestMessage,CancellationToken,Task<HttpResponseMessage>>? OnLookup;
        public Func<HttpRequestMessage,CancellationToken,Task<HttpResponseMessage>>? OnCatalogue;
        public DcsCacheClient Client(HttpClient http,TimeProvider clock,TimeSpan? poll=null,TimeSpan? metadataAge=null)=>new(http,new Uri("http://localhost/"),options:new(){EnableNegativeCache=true,NegativeCacheClock=clock,CataloguePollInterval=poll??TimeSpan.FromMilliseconds(15),MaxMetadataAge=metadataAge??TimeSpan.FromSeconds(30)});
        public static HttpResponseMessage Json(string text){var r=new HttpResponseMessage(HttpStatusCode.OK){Content=new StringContent(text,Encoding.UTF8,"application/json")};r.Headers.Add("X-Dcs-Cluster-Id","test-cluster");return r;}
        public static HttpResponseMessage Lookup(bool found,int generation,int dataset=1)=>Json(JsonSerializer.Serialize(new{results=new[]{new{dataset_id=dataset,generation,status=found?"found":"not_found",value=(object?)null,error=(string?)null,freshness_unknown=false}}}));
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request,CancellationToken ct)
        {
            if(request.RequestUri!.AbsolutePath.EndsWith("catalogue",StringComparison.Ordinal)){
                Interlocked.Increment(ref _catalogues);
                if(OnCatalogue is {} handler)return handler(request,ct);
                var datasets=new List<object>{new{dataset_id=1,schema_version=1,generation=Generation}};if(IncludePayment)datasets.Add(new{dataset_id=3,schema_version=1,generation=1});
                return Task.FromResult(Json(JsonSerializer.Serialize(new{cluster_id="test-cluster",verified=true,verification_age_ms=0,datasets})));
            }
            Interlocked.Increment(ref _lookups);return OnLookup?.Invoke(request,ct)??Task.FromResult(Lookup(Generation>=2,Generation));
        }
    }
}
