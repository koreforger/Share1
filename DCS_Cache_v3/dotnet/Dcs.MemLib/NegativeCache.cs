using System.Text.Json;

namespace Dcs.MemLib;

internal sealed class NegativeCache : IDisposable
{
    private sealed record Policy(int Capacity,long Bytes,TimeSpan Ttl,TimeSpan MaxAge);
    private sealed class Budget(int capacity,long bytes)
    {
        private int _count; private long _bytes;
        public int Count=>Volatile.Read(ref _count);
        public long Bytes=>Interlocked.Read(ref _bytes);
        public bool Reserve(long amount)
        {
            while(true){var n=Count;if(n>=capacity)return false;if(Interlocked.CompareExchange(ref _count,n+1,n)==n)break;}
            while(true){var n=Bytes;if(amount>bytes-n){Interlocked.Decrement(ref _count);return false;}if(Interlocked.CompareExchange(ref _bytes,n+amount,n)==n)return true;}
        }
        public void Release(long amount){Interlocked.Add(ref _bytes,-amount);Interlocked.Decrement(ref _count);}
    }
    private sealed record Miss(string Key,long Charge,long Expires);
    // LRU locks are per dataset partition. There is no global lock on hits.
    private sealed class MissStore
    {
        public readonly object Gate=new();
        private readonly Dictionary<string,LinkedListNode<Miss>> _keys=new(StringComparer.Ordinal);
        private readonly LinkedList<Miss> _lru=new();
        private readonly Budget _budget; private readonly Action _evicted;
        private long _bytes; private bool _retired;
        public MissStore(Budget budget,Action evicted){_budget=budget;_evicted=evicted;}
        public int Count{get{lock(Gate)return _keys.Count;}}
        private void Remove(LinkedListNode<Miss> node,bool eviction)
        {
            _keys.Remove(node.Value.Key);_lru.Remove(node);_bytes-=node.Value.Charge;_budget.Release(node.Value.Charge);
            if(eviction)_evicted();
        }
        public bool Find(string key,long now)
        {
            lock(Gate){
                if(_retired||!_keys.TryGetValue(key,out var node))return false;
                if(now>=node.Value.Expires){Remove(node,false);return false;}
                _lru.Remove(node);_lru.AddFirst(node);return true;
            }
        }
        public bool Admit(string key,long now,long expires,Policy policy)
        {
            // Caller holds Gate and checks the captured authority state first.
            if(_retired)return false;
            if(_keys.TryGetValue(key,out var present)){
                if(now<present.Value.Expires)return false; // No sliding TTL.
                Remove(present,false);
            }
            var charge=checked(128L+2L*key.Length);
            if(charge>policy.Bytes)return false;
            while(_keys.Count>=policy.Capacity||charge>policy.Bytes-_bytes){if(_lru.Last is not {} last)return false;Remove(last,true);}
            while(!_budget.Reserve(charge)){if(_lru.Last is not {} last)return false;Remove(last,true);}
            var node=_lru.AddFirst(new Miss(key,charge,expires));_keys.Add(key,node);_bytes+=charge;return true;
        }
        public void Retire()
        {
            lock(Gate){
                if(_retired)return;_retired=true;
                foreach(var node in _lru)_budget.Release(node.Charge);
                _keys.Clear();_keys.TrimExcess();_lru.Clear();_bytes=0;
            }
        }
    }
    private sealed record Partition(ulong Generation,long Verified,long Age,MissStore Store,ulong? Source=null,ulong? Created=null);
    private readonly Partition[] _states;
    private readonly Policy[] _policies;
    private readonly DcsCacheOptions _options;
    private readonly CancellationTokenSource _stop=new();
    private readonly TimeProvider _clock;
    private readonly Budget _budget;
    private readonly HttpClient _http;
    private readonly Uri _catalogue;
    private readonly Action<string> _acceptCluster;
    private string? _cluster,_scope;
    private long _hits,_admissions,_evictions,_invalidations,_rejections;
    private int _disposed;
    public long Hits=>Interlocked.Read(ref _hits);
    public long Admissions=>Interlocked.Read(ref _admissions);
    public long Evictions=>Interlocked.Read(ref _evictions);
    public long Invalidations=>Interlocked.Read(ref _invalidations);
    public long AdmissionRejections=>Interlocked.Read(ref _rejections);
    public int EntryCount=>_budget.Count;
    public long EstimatedBytes=>_budget.Bytes;
    public string SecurityScope=>_http.DefaultRequestHeaders.Authorization?.ToString()??"";
    public static void ValidateOptions(DcsCacheOptions options)
    {
        if(options.NegativeCacheMaxEstimatedBytesPerDataset is <256 or >4294967296L||options.GlobalNegativeCacheMaxEstimatedBytes is <256 or >17179869184L||options.NegativeCachePolicies is null||options.NegativeCacheClock is null)
            throw new ArgumentOutOfRangeException(nameof(options),"Invalid negative-cache budget or policy.");
        foreach(var (id,p) in options.NegativeCachePolicies){
            if(DatasetContracts.IndexOf(id)<0||p is null||p.Capacity is <1 or >1000000||p.MaxEstimatedBytes is <256 or >4294967296L||p.Ttl<=TimeSpan.Zero||p.Ttl>TimeSpan.FromDays(7)||p.MaxMetadataAge<=TimeSpan.Zero)
                throw new ArgumentOutOfRangeException(nameof(options),"Invalid per-dataset negative-cache policy.");
        }
    }
    public NegativeCache(HttpClient http,Uri endpoint,DcsCacheOptions options,Action<string> acceptCluster)
    {
        ValidateOptions(options);_http=http;_catalogue=new(endpoint,"v1/catalogue");_options=options;_clock=options.NegativeCacheClock;_acceptCluster=acceptCluster;
        _budget=new(options.GlobalNegativeCacheCapacity,options.GlobalNegativeCacheMaxEstimatedBytes);
        // Snapshot mutable configuration once; later application dictionary edits
        // cannot race operational policy during lookups.
        _policies=DatasetContracts.All.Select(dataset=>{
            options.NegativeCachePolicies.TryGetValue(dataset.Id,out var p);
            return new Policy(p?.Capacity??options.NegativeCacheCapacityPerDataset,p?.MaxEstimatedBytes??options.NegativeCacheMaxEstimatedBytesPerDataset,p?.Ttl??options.NegativeCacheTtl,p?.MaxMetadataAge??options.MaxMetadataAge);
        }).ToArray();
        _states=Enumerable.Range(0,DatasetContracts.Count).Select(_=>Empty(0)).ToArray();_ = Task.Run(PollLoop);
    }
    private Partition Empty(ulong generation)=>new(generation,0,0,new MissStore(_budget,()=>{Interlocked.Increment(ref _evictions);if(_options.EnableTelemetry)SdkTelemetry.NegativeEvictions.Add(1);}));
    public ulong Generation(uint id)=>Volatile.Read(ref _states[DatasetContracts.RequireIndex(id)]).Generation;
    private bool Fresh(Partition state,int index)=>state.Verified>0&&_scope==SecurityScope&&_clock.GetElapsedTime(state.Verified).TotalMilliseconds+state.Age<_policies[index].MaxAge.TotalMilliseconds;
    public IReadOnlyList<DatasetCacheDiagnostics> Diagnostics()=>Enumerable.Range(0,DatasetContracts.Count).Select(i=>{
        var s=Volatile.Read(ref _states[i]);return new DatasetCacheDiagnostics(DatasetContracts.All[i].Id,s.Generation,Fresh(s,i),s.Store.Count,s.Verified>0?_clock.GetElapsedTime(s.Verified).TotalMilliseconds+s.Age:null);
    }).ToArray();
    private bool Replace(int index,Partition old,Partition next)
    {
        if(Interlocked.CompareExchange(ref _states[index],next,old)!=old)return false;
        if(!ReferenceEquals(old.Store,next.Store)){var hadEntries=old.Store.Count>0;old.Store.Retire();if(hadEntries||old.Generation!=next.Generation){Interlocked.Increment(ref _invalidations);if(_options.EnableTelemetry)SdkTelemetry.NegativeInvalidations.Add(1);}}
        return true;
    }
    private void Disable()
    {
        for(var i=0;i<_states.Length;i++)Disable(i);
    }
    private void Disable(int index){while(true){var old=Volatile.Read(ref _states[index]);if(old.Verified==0&&old.Store.Count==0)return;if(Replace(index,old,Empty(old.Generation)))return;}}
    private static string Key(LookupOperation operation)=>JsonSerializer.Serialize<LookupOperation>(operation);
    // Polling replaces the verification envelope even when its immutable
    // generation/store are unchanged. That does not invalidate retained misses.
    private static bool SamePartition(Partition old,Partition current)=>old.Generation==current.Generation&&ReferenceEquals(old.Store,current.Store);
    public bool TryGet(LookupOperation operation,out LookupWireResult? result)
    {
        result=null;var index=DatasetContracts.RequireIndex(operation.DatasetId);var state=Volatile.Read(ref _states[index]);
        if(Volatile.Read(ref _disposed)!=0||!Fresh(state,index))return false;
        string key;try{key=Key(operation);}catch(ArgumentException){return false;}
        if(!state.Store.Find(key,_clock.GetTimestamp()))return false;
        var current=Volatile.Read(ref _states[index]);
        if(Volatile.Read(ref _disposed)!=0||!SamePartition(state,current)||!Fresh(current,index))return false;
        Interlocked.Increment(ref _hits);
        if(_options.EnableTelemetry)SdkTelemetry.NegativeHits.Add(1);
        result=new(){DatasetId=operation.DatasetId,Generation=current.Generation,Status=LookupStatus.NotFound,Value=null,Error=null,FreshnessUnknown=false,Transport="negative-cache",SourceReadUnixMs=current.Source,SnapshotCreatedUnixMs=current.Created};return true;
    }
    public void Observe(LookupOperation operation,LookupWireResult result,string scope)
    {
        if(Volatile.Read(ref _disposed)!=0||scope!=SecurityScope||scope!=_scope)return;
        var index=DatasetContracts.RequireIndex(operation.DatasetId);
        while(true){
            var state=Volatile.Read(ref _states[index]);
            if(result.Generation>state.Generation){if(!Replace(index,state,Empty(result.Generation)))continue;return;}
            if(result.Status!=LookupStatus.NotFound||result.Generation!=state.Generation||result.FreshnessUnknown||result.Stale||!Fresh(state,index))return;
            var key=Key(operation);
            lock(state.Store.Gate){
                var current=Volatile.Read(ref _states[index]);
                if(Volatile.Read(ref _disposed)!=0||!SamePartition(state,current)||!Fresh(current,index))return;
                var now=_clock.GetTimestamp();
                var expires=checked(now+(long)(_policies[index].Ttl.TotalSeconds*_clock.TimestampFrequency));
                if(state.Store.Admit(key,now,expires,_policies[index])){Interlocked.Increment(ref _admissions);if(_options.EnableTelemetry)SdkTelemetry.NegativeAdmissions.Add(1);}
                else {Interlocked.Increment(ref _rejections);if(_options.EnableTelemetry)SdkTelemetry.NegativeRejections.Add(1);}
            }
            return;
        }
    }
    private async Task PollLoop()
    {
        try{
            while(!_stop.IsCancellationRequested){
                try{
                    using var timeout=CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);timeout.CancelAfter(TimeSpan.FromSeconds(5));
                    var scope=SecurityScope;var start=_clock.GetTimestamp();
                    using var response=await _http.GetAsync(_catalogue,HttpCompletionOption.ResponseHeadersRead,timeout.Token).ConfigureAwait(false);response.EnsureSuccessStatusCode();
                    var bytes=await DcsCacheClient.ReadBoundedAsync(response.Content,timeout.Token).ConfigureAwait(false);using var doc=JsonDocument.Parse(bytes);
                    var root=doc.RootElement;var cluster=root.GetProperty("cluster_id").GetString();
                    if(cluster is not null){cluster=DcsCacheClient.NormalizeClusterIdentity(cluster);_acceptCluster(cluster);}
                    if(cluster is null||_cluster is not null&&cluster!=_cluster||!root.GetProperty("verified").GetBoolean()||scope!=SecurityScope)throw new DcsProtocolException("Unverified/different catalogue authority.");
                    if(Volatile.Read(ref _disposed)!=0)return;
                    if(scope!=_scope)Disable();
                    _cluster=cluster;_scope=scope;
                    var age=checked(root.GetProperty("verification_age_ms").GetInt64()+(long)_clock.GetElapsedTime(start).TotalMilliseconds);
                    if(age<0)throw new DcsProtocolException("Invalid catalogue age.");
                    var seen=new bool[DatasetContracts.Count];
                    foreach(var dataset in root.GetProperty("datasets").EnumerateArray()){
                        var id=dataset.GetProperty("dataset_id").GetUInt32();var index=DatasetContracts.IndexOf(id);
                        if(index<0||DatasetContracts.All[index].Decoder(dataset.GetProperty("schema_version").GetUInt32()) is null)continue;
                        if(seen[index])throw new DcsProtocolException("Duplicate catalogue dataset.");
                        var generation=dataset.GetProperty("generation").GetUInt64();if(generation==0||generation>long.MaxValue)throw new DcsProtocolException("Invalid catalogue generation.");
                        ulong? source=null,created=null;
                        if(dataset.TryGetProperty("snapshot",out var snapshot)){if(snapshot.TryGetProperty("source_read_unix_ms",out var s))source=s.GetUInt64();if(snapshot.TryGetProperty("created_unix_ms",out var c))created=c.GetUInt64();}
                        seen[index]=true;
                        while(true){
                            if(Volatile.Read(ref _disposed)!=0)return;
                            var old=Volatile.Read(ref _states[index]);if(generation<old.Generation)break;
                            var fresh=new Partition(generation,_clock.GetTimestamp(),age,generation==old.Generation?old.Store:Empty(generation).Store,source,created);
                            if(Replace(index,old,fresh))break;
                        }
                    }
                    for(var i=0;i<_states.Length;i++)if(!seen[i])Disable(i);
                }
                catch(Exception ex)when(ex is HttpRequestException or IOException or JsonException or InvalidOperationException or KeyNotFoundException or DcsProtocolException or DcsSchemaMismatchException or OperationCanceledException or OverflowException or FormatException or ArgumentException){Disable();}
                await Task.Delay(TimeSpan.FromMilliseconds(_options.CataloguePollInterval.TotalMilliseconds*(.9+Random.Shared.NextDouble()*.2)),_stop.Token).ConfigureAwait(false);
            }
        }catch(OperationCanceledException)when(_stop.IsCancellationRequested){}
        finally{if(Volatile.Read(ref _disposed)!=0)Disable();}
    }
    public void Dispose(){if(Interlocked.Exchange(ref _disposed,1)==0){_stop.Cancel();Disable();}}
}
