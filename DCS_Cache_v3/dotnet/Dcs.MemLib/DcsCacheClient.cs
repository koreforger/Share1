using System.Net.Http.Headers;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Dcs.MemLib;
public sealed record DatasetCacheDiagnostics(uint DatasetId,ulong Generation,bool NegativeCachingEligible,int NegativeEntries,double? MetadataAgeMs);
public sealed record CacheDiagnostics(string? ClusterId,long HttpLookupRequests,long ActiveMappedBytes,string? LocalError,long NegativeHits,long NegativeAdmissions,long NegativeEvictions,IReadOnlyList<DatasetCacheDiagnostics> Datasets)
{
    public int NegativeEntryCount { get; init; }
    public long NegativeEstimatedBytes { get; init; }
    public long NegativeInvalidations { get; init; }
    public long NegativeAdmissionRejections { get; init; }
}

public sealed partial class DcsCacheClient : IDisposable,ILookupBatchFactory
{
    public const int MaxBatchOperations = 1000;
    public const int MaxRequestBytes = 1024 * 1024;
    public const int MaxResponseBytes = 2 * 1024 * 1024;
    private readonly HttpClient _httpClient;
    private readonly bool _disposeHttpClient;
    private readonly Uri _baseAddress;
    private readonly TimeSpan _timeout;
    private readonly DcsCacheOptions _options;
    private readonly LocalSnapshots? _local;
    private readonly NegativeCache? _negative;
    private int _disposed;
    private readonly long[] _highWater=new long[DatasetContracts.Count];
    private string? _clusterIdentity;
    public ulong LatestKnownGeneration(uint datasetId)=>Math.Max(Math.Max((ulong)Interlocked.Read(ref _highWater[DatasetContracts.RequireIndex(datasetId)]),_negative?.Generation(datasetId)??0),_local?.Generation(datasetId)??0);
    private long _remoteRequests;
    private readonly long _telemetryId;
    public long RemoteRequestCount => Interlocked.Read(ref _remoteRequests);
    public string? LocalSnapshotError => _local?.LastError;
    public long LocalMappedBytes=>_local?.MappedBytes??0;
    public CacheDiagnostics GetDiagnostics()=>new(_clusterIdentity,RemoteRequestCount,LocalMappedBytes,LocalSnapshotError,_negative?.Hits??0,_negative?.Admissions??0,_negative?.Evictions??0,_negative?.Diagnostics()??Array.Empty<DatasetCacheDiagnostics>()){NegativeEntryCount=_negative?.EntryCount??0,NegativeEstimatedBytes=_negative?.EstimatedBytes??0,NegativeInvalidations=_negative?.Invalidations??0,NegativeAdmissionRejections=_negative?.AdmissionRejections??0};
    private static readonly JsonSerializerOptions JsonOptions = CreateJsonOptions();

    // Caller owns HttpClient; this client never changes its shared settings.
    public DcsCacheClient(HttpClient httpClient, Uri baseAddress, TimeSpan? timeout = null, DcsCacheOptions? options = null,bool disposeHttpClient=false)
    {
        ArgumentNullException.ThrowIfNull(httpClient);
        ArgumentNullException.ThrowIfNull(baseAddress);
        if (!baseAddress.IsAbsoluteUri || (baseAddress.Scheme != "https" && baseAddress.Scheme != "http") ||
            !string.IsNullOrEmpty(baseAddress.Query) || !string.IsNullOrEmpty(baseAddress.Fragment) || !string.IsNullOrEmpty(baseAddress.UserInfo))
            throw new ArgumentException("Base address must be an absolute HTTP(S) URL without credentials, query or fragment.", nameof(baseAddress));
        _httpClient = httpClient;
        _disposeHttpClient=disposeHttpClient;
        _baseAddress = new Uri(baseAddress.AbsoluteUri.TrimEnd('/') + "/");
        _timeout = timeout ?? TimeSpan.FromSeconds(10);
        _options = options ?? new();
        if (_timeout <= TimeSpan.Zero || _timeout.TotalMilliseconds > uint.MaxValue - 1)
            throw new ArgumentOutOfRangeException(nameof(timeout));
        if (_options.ManifestPollInterval <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(options));
        if (_options.NegativeCacheCapacityPerDataset is < 1 or > 1000000 || _options.GlobalNegativeCacheCapacity is < 1 or > 3000000 || _options.NegativeCacheTtl <= TimeSpan.Zero || _options.NegativeCacheTtl > TimeSpan.FromDays(7) || _options.MaxMetadataAge <= TimeSpan.Zero || _options.CataloguePollInterval <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(options));
        NegativeCache.ValidateOptions(_options);
        if (_options.Mode != CacheAccessMode.RemoteOnly)
        {
            if(string.IsNullOrWhiteSpace(_options.LocalSnapshotRoot))throw new ArgumentException("LocalSnapshotRoot is required for local/auto mode.",nameof(options));
            _local=new LocalSnapshots(_options.LocalSnapshotRoot,_options.ManifestPollInterval);
        }
        InitializeDatasets();
        _clusterIdentity=_options.ExpectedClusterId??_local?.ClusterId;
        if(_clusterIdentity is not null)_clusterIdentity=NormalizeClusterIdentity(_clusterIdentity);
        if(_local?.ClusterId is string localCluster && _clusterIdentity!=NormalizeClusterIdentity(localCluster)){_local.Dispose();throw new DcsProtocolException("Local snapshots belong to a different cluster.");}
        if(_options.EnableNegativeCache&&_options.Mode!=CacheAccessMode.LocalOnly)_negative=new NegativeCache(httpClient,_baseAddress,_options,EnsureClusterIdentity);
        if(_options.EnableTelemetry)_telemetryId=SdkTelemetry.Register(this);
    }

    public LookupBatch CreateBatch() => new(this);
    internal bool ExistsLocal(uint dataset,long accountNumber)
    {
        var start=_options.EnableTelemetry?System.Diagnostics.Stopwatch.GetTimestamp():0;
        try{
        if(_local is null)throw new DcsDatasetUnavailableException("Synchronous access requires a configured local snapshot.");
        using var lease=_local.Acquire();var found=lease.Snapshot(dataset).Find(accountNumber)>=0;
        if(start!=0){SdkTelemetry.Operations.Add(1);SdkTelemetry.Outcome(dataset,found?"found":"not_found");}return found;
        }catch{if(start!=0)SdkTelemetry.Failures.Add(1);throw;}
        finally{if(start!=0)SdkTelemetry.RecordDuration(start,"mmap");}
    }
    internal T? FetchLocal<T>(uint dataset,long accountNumber) where T:class
    {
        var start=_options.EnableTelemetry?System.Diagnostics.Stopwatch.GetTimestamp():0;
        try{
        if(_local is null)throw new DcsDatasetUnavailableException("Synchronous access requires a configured local snapshot.");
        using var lease=_local.Acquire();var raw=lease.Snapshot(dataset).Fetch(accountNumber);var value=raw is null?null:raw as T??throw new DcsProtocolException("Value record does not match the generated binding.");
        if(start!=0){SdkTelemetry.Operations.Add(1);SdkTelemetry.Outcome(dataset,value is null?"not_found":"found");}return value;
        }catch{if(start!=0)SdkTelemetry.Failures.Add(1);throw;}
        finally{if(start!=0)SdkTelemetry.RecordDuration(start,"mmap");}
    }
    internal bool ExistsLocal(uint dataset,Guid key){
        var start=_options.EnableTelemetry?System.Diagnostics.Stopwatch.GetTimestamp():0;
        try{
            if(_local is null)throw new DcsDatasetUnavailableException("Synchronous access requires a configured local snapshot.");
            using var lease=_local.Acquire();var found=lease.Snapshot(dataset).Find(key)>=0;
            if(start!=0){SdkTelemetry.Operations.Add(1);SdkTelemetry.Outcome(dataset,found?"found":"not_found");}return found;
        }catch{if(start!=0)SdkTelemetry.Failures.Add(1);throw;}finally{if(start!=0)SdkTelemetry.RecordDuration(start,"mmap");}
    }
    internal bool ExistsLocal(uint dataset,string key){
        var start=_options.EnableTelemetry?System.Diagnostics.Stopwatch.GetTimestamp():0;
        try{
            if(_local is null)throw new DcsDatasetUnavailableException("Synchronous access requires a configured local snapshot.");
            using var lease=_local.Acquire();var found=lease.Snapshot(dataset).Find(key)>=0;
            if(start!=0){SdkTelemetry.Operations.Add(1);SdkTelemetry.Outcome(dataset,found?"found":"not_found");}return found;
        }catch{if(start!=0)SdkTelemetry.Failures.Add(1);throw;}finally{if(start!=0)SdkTelemetry.RecordDuration(start,"mmap");}
    }
    internal LookupOutcome<T> ExecuteLocal<T>(LookupOperation operation,Func<LookupWireResult,T> convert)
    {
        var start=_options.EnableTelemetry?System.Diagnostics.Stopwatch.GetTimestamp():0;
        try{
        if(_local is null)throw new DcsDatasetUnavailableException("Synchronous access requires a configured local snapshot.");
        using var lease=_local.Acquire();var result=lease.Lookup(operation);
        if(start!=0){SdkTelemetry.Operations.Add(1);SdkTelemetry.Outcome(result);}return new(result,convert(result));
        }catch{if(start!=0)SdkTelemetry.Failures.Add(1);throw;}
        finally{if(start!=0)SdkTelemetry.RecordDuration(start,"mmap");}
    }
    private bool TryLocalBatch(LookupOperation[] operations,out LookupWireResult[] results)
    {
        results=[];if(_local is null)return false;
        try{using var lease=_local.Acquire();results=new LookupWireResult[operations.Length];for(var i=0;i<operations.Length;i++){
            try{results[i]=lease.Lookup(operations[i]);}
            catch(DcsDatasetUnavailableException)when(_options.Mode==CacheAccessMode.Auto){results[i]=null!;}
            catch(DcsDatasetUnavailableException ex){results[i]=new(){DatasetId=operations[i].DatasetId,Generation=0,Status=LookupStatus.DatasetUnavailable,Error=ex.Message,Value=null,Transport="mmap"};}
        }return true;}
        catch(DcsDatasetUnavailableException)when(_options.Mode==CacheAccessMode.Auto){return false;}
    }
    public void Dispose(){if(Interlocked.Exchange(ref _disposed,1)==0){if(_telemetryId!=0)SdkTelemetry.Remove(_telemetryId);_negative?.Dispose();_local?.Dispose();if(_disposeHttpClient)_httpClient.Dispose();}}

    internal async Task<LookupOutcome<T>> ExecuteAsync<T>(LookupOperation operation, Func<LookupWireResult, T> convert, CancellationToken cancellationToken)
    {
        var results = await ExecuteBatchAsync([operation], cancellationToken).ConfigureAwait(false);
        return new(results[0], convert(results[0]));
    }

    internal Task<LookupWireResult[]> ExecuteBatchAsync(LookupOperation[] operations,CancellationToken cancellationToken)=>
        _options.EnableTelemetry?ExecuteMeasuredBatchAsync(operations,cancellationToken):ExecuteBatchCoreAsync(operations,cancellationToken);
    private async Task<LookupWireResult[]> ExecuteMeasuredBatchAsync(LookupOperation[] operations,CancellationToken cancellationToken)
    {
        var start=System.Diagnostics.Stopwatch.GetTimestamp();var transport="unresolved";
        try {
            var results=await ExecuteBatchCoreAsync(operations,cancellationToken).ConfigureAwait(false);
            transport=SdkTelemetry.Transport(results);
            SdkTelemetry.Operations.Add(results.Length);
            foreach(var result in results)SdkTelemetry.Outcome(result);
            if(results.Any(r=>r.Status is not(LookupStatus.Found or LookupStatus.NotFound)))SdkTelemetry.Failures.Add(1);
            return results;
        } catch(OperationCanceledException)when(cancellationToken.IsCancellationRequested){SdkTelemetry.Cancellations.Add(1);throw;}
        catch{SdkTelemetry.Failures.Add(1);throw;}
        finally{SdkTelemetry.RecordDuration(start,transport);}
    }
    private async Task<LookupWireResult[]> ExecuteBatchCoreAsync(LookupOperation[] operations, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed)!=0,this);
        if (operations.Length is < 1 or > MaxBatchOperations) throw new ArgumentOutOfRangeException(nameof(operations), "Batch must contain 1..1000 operations.");
        string?[]? errors=null;
        for(var i=0;i<operations.Length;i++){if(operations[i].KeyError is {}error){errors??=new string?[operations.Length];errors[i]=error;}}
        if(errors is not null)return await ExecuteValidatedSubsetAsync(operations,errors,cancellationToken).ConfigureAwait(false);
        if(TryLocalBatch(operations,out var local)){
            if(Array.IndexOf(local,null)<0)return local;
            var missing=Enumerable.Range(0,local.Length).Where(i=>local[i] is null).ToArray();
            if(missing.Length==0)return local;
            if(missing.Length==operations.Length)return await ExecuteRemoteCachedAsync(operations,cancellationToken).ConfigureAwait(false);
            try{var remote=await ExecuteRemoteCachedAsync(missing.Select(i=>operations[i]).ToArray(),cancellationToken).ConfigureAwait(false);for(var i=0;i<missing.Length;i++)local[missing[i]]=remote[i];return local;}
            catch(Exception ex)when(ex is DcsTransportException or DcsProtocolException or DcsSchemaMismatchException or OperationCanceledException){throw new PartialBatchFailure(ex,local);}
        }
        return await ExecuteRemoteCachedAsync(operations,cancellationToken).ConfigureAwait(false);
    }
    private async Task<LookupWireResult[]> ExecuteValidatedSubsetAsync(LookupOperation[] operations,string?[] errors,CancellationToken ct)
    {
        var results=new LookupWireResult[operations.Length];var valid=new List<int>();
        for(var i=0;i<operations.Length;i++){
            if(errors[i]is{}error)results[i]=new(){DatasetId=operations[i].DatasetId,Generation=LatestKnownGeneration(operations[i].DatasetId),Status=LookupStatus.InvalidKey,Value=null,Error=error,FreshnessUnknown=true,Transport="validation"};
            else valid.Add(i);
        }
        if(valid.Count==0)return results;
        try{
            var completed=await ExecuteBatchCoreAsync(valid.Select(i=>operations[i]).ToArray(),ct).ConfigureAwait(false);
            for(var i=0;i<valid.Count;i++)results[valid[i]]=completed[i];return results;
        }catch(PartialBatchFailure partial){
            for(var i=0;i<valid.Count;i++)if(partial.Partial[i]is{}result)results[valid[i]]=result;
            throw new PartialBatchFailure(partial.InnerException!,results);
        }catch(Exception error)when(error is DcsTransportException or DcsProtocolException or DcsSchemaMismatchException or DcsDatasetUnavailableException or DcsLookupException or OperationCanceledException){throw new PartialBatchFailure(error,results);}
    }
    private async Task<LookupWireResult[]> ExecuteRemoteCachedAsync(LookupOperation[] operations,CancellationToken cancellationToken)
    {
        // One parent budget spans initial execution, its safe retry and any
        // generation reconciliation. Per-send deadlines may only shorten it.
        using var budget=CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(_timeout);
        try{return await ExecuteRemoteCachedCoreAsync(operations,budget.Token).ConfigureAwait(false);}
        catch(OperationCanceledException ex)when(!cancellationToken.IsCancellationRequested){throw new DcsTransportException("Cache execution timed out.",inner:ex);}
    }
    private async Task<LookupWireResult[]> ExecuteRemoteCachedCoreAsync(LookupOperation[] operations,CancellationToken cancellationToken)
    {
        if(_negative is null)return await SendRemoteBatchAsync(operations,cancellationToken).ConfigureAwait(false);
        var securityScope=_negative.SecurityScope;
        var results=new LookupWireResult[operations.Length];var remaining=new List<int>();var cached=new List<int>();
        for(var i=0;i<operations.Length;i++){if(_negative.TryGet(operations[i],out var hit)){results[i]=hit!;cached.Add(i);}else remaining.Add(i);}
        if(remaining.Count>0){var remoteOperations=remaining.Select(i=>operations[i]).ToArray();var remote=await SendRemoteBatchAsync(remoteOperations,cancellationToken).ConfigureAwait(false);for(var i=0;i<remaining.Count;i++){results[remaining[i]]=remote[i];_negative.Observe(remoteOperations[i],remote[i],securityScope);}}
        var reconcile=cached.Where(i=>results[i].Generation<_negative.Generation(operations[i].DatasetId)).ToArray();
        if(reconcile.Length>0){var retryOperations=reconcile.Select(i=>operations[i]).ToArray();var retried=await SendRemoteBatchAsync(retryOperations,cancellationToken).ConfigureAwait(false);for(var i=0;i<reconcile.Length;i++){results[reconcile[i]]=retried[i];_negative.Observe(retryOperations[i],retried[i],securityScope);}}
        return results;
    }
    private async Task<LookupWireResult[]> SendRemoteBatchAsync(LookupOperation[] operations,CancellationToken cancellationToken)
    {
        byte[] body;
        Guid requestId=default;
        try { if(_options.UseBinaryProtocol){(body,requestId)=BinaryProtocol.Encode(operations,id=>Math.Max(_negative?.Generation(id)??0,LatestKnownGeneration(id)));}else {
            var preferences=operations.Select(o=>o.DatasetId).Distinct().ToDictionary(id=>id,id=>LatestKnownGeneration(id));
            var schemas=operations.Select(o=>o.DatasetId).Distinct().ToDictionary(id=>id,id=>DatasetContracts.Find(id)!.PreferredWireSchema);
            body = schemas.Values.Any(v=>v!=1)?JsonSerializer.SerializeToUtf8Bytes(new { operations,min_preferred_generations=preferences,schema_versions=schemas },JsonOptions):preferences.Values.Any(g=>g>0)?JsonSerializer.SerializeToUtf8Bytes(new { operations,min_preferred_generations=preferences }, JsonOptions):JsonSerializer.SerializeToUtf8Bytes(new { operations }, JsonOptions);
        } }
        catch (ArgumentException ex) { throw new DcsLookupException($"Request contains an unsupported key value: {ex.GetType().Name}."); }
        if (body.Length > MaxRequestBytes) throw new ArgumentException("Request exceeds 1 MiB.", nameof(operations));
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(_timeout);
        try
        {
            for(var attempt=0;;attempt++)
            {
            try{
            using var request = new HttpRequestMessage(HttpMethod.Post, new Uri(_baseAddress, "v1/lookups"));
            request.Content = new ByteArrayContent(body);
            var mediaType=_options.UseBinaryProtocol?"application/vnd.dcs.lookup":"application/json";
            request.Content.Headers.ContentType = new MediaTypeHeaderValue(mediaType);
            Interlocked.Increment(ref _remoteRequests);
            if(_options.EnableTelemetry)SdkTelemetry.RemoteRequests.Add(1);
            using var response = await _httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, deadline.Token).ConfigureAwait(false);
            if (!response.IsSuccessStatusCode) throw new DcsTransportException($"Cache service returned HTTP {(int)response.StatusCode}.", response.StatusCode);
            if(!response.Headers.TryGetValues("X-Dcs-Cluster-Id",out var identities))throw new DcsProtocolException("Missing service cluster identity.");
            var identityValues=identities.ToArray();if(identityValues.Length!=1)throw new DcsProtocolException("Ambiguous cluster identity.");EnsureClusterIdentity(identityValues[0]);
            if (response.Content.Headers.ContentType?.MediaType != mediaType) throw new DcsProtocolException("Unexpected lookup response media type.");
            var bytes=await ReadBoundedAsync(response.Content,deadline.Token).ConfigureAwait(false);
            if(_options.UseBinaryProtocol){var binary=BinaryProtocol.Decode(bytes,requestId,operations);ValidateResults(operations,binary);ObserveGenerations(binary);return binary;}
            BatchWireResponse? decoded;
            try { decoded = JsonSerializer.Deserialize<BatchWireResponse>(bytes, JsonOptions); }
            catch (JsonException ex) { throw new DcsProtocolException("Malformed lookup response.", ex); }
            var results = decoded?.Results ?? throw new DcsProtocolException("Missing results.");
            ValidateResults(operations, results);
            ObserveGenerations(results);
            return results;
            }catch(Exception ex)when(attempt==0&&!deadline.IsCancellationRequested&&(ex is HttpRequestException or IOException)){
                await Task.Delay(TimeSpan.FromMilliseconds(10),deadline.Token).ConfigureAwait(false);
            }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { throw; }
        catch (OperationCanceledException ex) { throw new DcsTransportException("Cache request timed out.", inner: ex); }
        catch (HttpRequestException ex) { throw new DcsTransportException("Cache request failed.", inner: ex); }
        catch (IOException ex) { throw new DcsTransportException("Cache response stream failed.", inner: ex); }
    }
    internal static string NormalizeClusterIdentity(string identity)=>Guid.TryParse(identity,out var id)?id.ToString("D"):identity;
    private void EnsureClusterIdentity(string identity)
    {
        if(string.IsNullOrWhiteSpace(identity)||identity.Length>256)throw new DcsProtocolException("Invalid service cluster identity.");
        identity=NormalizeClusterIdentity(identity);var previous=Interlocked.CompareExchange(ref _clusterIdentity,identity,null);
        if(previous is not null&&previous!=identity)throw new DcsSchemaMismatchException("Cluster identity changed; create a new client after coordinated reset.");
    }
    private void ObserveGenerations(LookupWireResult[] results)
    {
        foreach(var result in results)
        {
            var index=DatasetContracts.RequireIndex(result.DatasetId);if(result.Generation>long.MaxValue)continue;
            while(true){var old=Interlocked.Read(ref _highWater[index]);if((ulong)old>=result.Generation){if((ulong)old>result.Generation)result.Stale=true;break;}if(Interlocked.CompareExchange(ref _highWater[index],(long)result.Generation,old)==old)break;}
            if(result.Generation<LatestKnownGeneration(result.DatasetId))result.Stale=true;
        }
    }

    private static void ValidateResults(LookupOperation[] operations, LookupWireResult[] results)
    {
        if (results.Length != operations.Length) throw new DcsProtocolException("Result count does not match request.");
        var generations = new Dictionary<uint,ulong>();
        for (var i = 0; i < results.Length; i++)
        {
            var result = results[i] ?? throw new DcsProtocolException("Null result.");
            if (result.DatasetId != operations[i].DatasetId || result.Generation>long.MaxValue || result.Generation == 0 && (result.Status is LookupStatus.Found or LookupStatus.NotFound) || result.SourceReadUnixMs>253402300799999 || result.SnapshotCreatedUnixMs>253402300799999) throw new DcsProtocolException("Invalid dataset, generation or timestamp.");
            if (generations.TryGetValue(result.DatasetId,out var generation) && generation != result.Generation) throw new DcsProtocolException("Dataset batch returned inconsistent generations.");
            generations[result.DatasetId] = result.Generation;
            var needsValue = operations[i].ReturnsValue && result.Status == LookupStatus.Found;
            if (needsValue != (result.Value is not null)) throw new DcsProtocolException("Unexpected or missing value.");
            if(result.Value is JsonElement raw)result.Value=DatasetValueCodecs.DecodeJson(result.DatasetId,raw,JsonOptions);
            if(result.Value is not null&&!DatasetValueCodecs.Matches(result.DatasetId,result.Value))throw new DcsProtocolException("Value record does not match its dataset.");
            if ((result.Status is not (LookupStatus.Found or LookupStatus.NotFound)) != !string.IsNullOrWhiteSpace(result.Error)) throw new DcsProtocolException("Invalid error/status combination.");
        }
    }
    internal static async Task<byte[]> ReadBoundedAsync(HttpContent content,CancellationToken ct)
    {
        if(content.Headers.ContentLength>MaxResponseBytes)throw new DcsProtocolException("Response exceeds size limit.");
        await using var stream=await content.ReadAsStreamAsync(ct).ConfigureAwait(false);using var buffer=new MemoryStream();var chunk=new byte[8192];int read;
        while((read=await stream.ReadAsync(chunk,ct).ConfigureAwait(false))!=0){if(buffer.Length+read>MaxResponseBytes)throw new DcsProtocolException("Response exceeds size limit.");buffer.Write(chunk,0,read);}return buffer.ToArray();
    }

    private static JsonSerializerOptions CreateJsonOptions()
    {
        var options = new JsonSerializerOptions { PropertyNameCaseInsensitive = false };
        options.Converters.Add(new JsonStringEnumConverter<LookupStatus>(JsonNamingPolicy.SnakeCaseLower, allowIntegerValues: false));
        return options;
    }
}
