using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace Dcs.MemLib;

internal static class SdkTelemetry
{
    internal const string MeterName="Dcs.MemLib";
    private static readonly Meter Meter=new(MeterName,"0.2.0");
    private static readonly ConcurrentDictionary<long,WeakReference<DcsCacheClient>> Clients=new();
    private static long _nextId;
    internal static readonly Counter<long> RemoteRequests=Meter.CreateCounter<long>("dcs.client.http.lookup_requests",unit:"{request}");
    internal static readonly Counter<long> Operations=Meter.CreateCounter<long>("dcs.client.lookup.operations",unit:"{operation}");
    private static readonly Counter<long> Outcomes=Meter.CreateCounter<long>("dcs.client.lookup.outcomes",unit:"{operation}");
    private static readonly Counter<long> Stale=Meter.CreateCounter<long>("dcs.client.lookup.stale",unit:"{operation}");
    internal static readonly Counter<long> Failures=Meter.CreateCounter<long>("dcs.client.lookup.failures",unit:"{execution}");
    internal static readonly Counter<long> Cancellations=Meter.CreateCounter<long>("dcs.client.lookup.cancellations",unit:"{execution}");
    internal static readonly Counter<long> NegativeHits=Meter.CreateCounter<long>("dcs.client.negative.hits",unit:"{hit}");
    internal static readonly Counter<long> NegativeAdmissions=Meter.CreateCounter<long>("dcs.client.negative.admissions",unit:"{entry}");
    internal static readonly Counter<long> NegativeEvictions=Meter.CreateCounter<long>("dcs.client.negative.evictions",unit:"{entry}");
    internal static readonly Counter<long> NegativeInvalidations=Meter.CreateCounter<long>("dcs.client.negative.invalidations",unit:"{partition}");
    internal static readonly Counter<long> NegativeRejections=Meter.CreateCounter<long>("dcs.client.negative.admission_rejections",unit:"{entry}");
    internal static readonly Histogram<double> Duration=Meter.CreateHistogram<double>("dcs.client.lookup.duration",unit:"s");
    static SdkTelemetry()
    {
        Meter.CreateObservableGauge("dcs.client.instances",()=>Live().LongCount(),unit:"{client}");
        Meter.CreateObservableGauge("dcs.client.negative.entries",()=>Sum(d=>d.NegativeEntryCount),unit:"{entry}");
        Meter.CreateObservableGauge("dcs.client.negative.estimated_bytes",()=>Sum(d=>d.NegativeEstimatedBytes),unit:"By");
        Meter.CreateObservableGauge("dcs.client.mapped.active_bytes",()=>Sum(d=>d.ActiveMappedBytes),unit:"By");
    }
    private static IEnumerable<DcsCacheClient> Live()
    {
        foreach(var (id,weak) in Clients){
            if(weak.TryGetTarget(out var client))yield return client;
            else Clients.TryRemove(id,out _);
        }
    }
    private static long Sum(Func<CacheDiagnostics,long> selector)
    {
        long sum=0;foreach(var client in Live())sum=checked(sum+selector(client.GetDiagnostics()));return sum;
    }
    internal static long Register(DcsCacheClient client)
    {
        var id=Interlocked.Increment(ref _nextId);
        if((id&63)==0)foreach(var _ in Live()){ } // Prune even without a collector.
        Clients[id]=new(client);return id;
    }
    internal static void Remove(long id){if(id!=0)Clients.TryRemove(id,out _);}
    internal static void RecordDuration(long start,string transport)=>
        Duration.Record(Stopwatch.GetElapsedTime(start).TotalSeconds,new KeyValuePair<string,object?>("transport",transport));
    internal static void Outcome(uint dataset,string status){
        if(DatasetContracts.IndexOf(dataset)>=0)Outcomes.Add(1,new("dataset",(int)dataset),new("status",status));
    }
    internal static void Outcome(LookupWireResult result){
        var status=result.Status switch{
            LookupStatus.Found=>"found",LookupStatus.NotFound=>"not_found",LookupStatus.InvalidKey=>"invalid_key",
            LookupStatus.DatasetUnavailable=>"dataset_unavailable",LookupStatus.SchemaMismatch=>"schema_mismatch",LookupStatus.NotAuthorised=>"not_authorised",_=>"failed"};
        Outcome(result.DatasetId,status);
        if(result.Stale&&DatasetContracts.IndexOf(result.DatasetId)>=0)Stale.Add(1,new KeyValuePair<string,object?>("dataset",(int)result.DatasetId));
    }
    internal static string Transport(LookupWireResult[] results)
    {
        string? transport=null;
        foreach(var result in results){
            var current=result.Transport switch{"mmap"=>"mmap","rest"=>"rest-json","rest-binary"=>"rest-binary","negative-cache"=>"negative-cache",_=>"unknown"};
            if(transport is not null&&transport!=current)return "mixed";
            transport=current;
        }
        return transport??"unknown";
    }
}
