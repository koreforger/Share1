using System.Buffers.Binary;
using System.Diagnostics;
using System.Text.Json;

// Test-only transport fault injection. No service hook or production code path.
internal sealed class DelayedResponses(HttpMessageHandler inner):DelegatingHandler(inner)
{
    private readonly int[] _held=new int[6];
    private long _start;
    private readonly List<object> _evidence=[];
    public void Start()=>Interlocked.Exchange(ref _start,Stopwatch.GetTimestamp());
    public object[] Evidence{get{lock(_evidence)return _evidence.ToArray();}}
    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request,CancellationToken ct)
    {
        var response=await base.SendAsync(request,ct).ConfigureAwait(false);
        var start=Interlocked.Read(ref _start);if(start==0||!response.IsSuccessStatusCode)return response;
        var elapsed=Stopwatch.GetElapsedTime(start).TotalSeconds;
        var phase=elapsed is >=19 and <20?0:elapsed is >=59 and <60?1:elapsed is >=99 and <100?2:-1;
        if(phase<0)return response;
        var metadata=request.RequestUri!.AbsolutePath.EndsWith("/catalogue",StringComparison.Ordinal);
        var lookup=request.RequestUri.AbsolutePath.EndsWith("/lookups",StringComparison.Ordinal);
        if(!metadata&&!lookup)return response;
        var slot=phase+(metadata?0:3);if(Volatile.Read(ref _held[slot])!=0)return response;
        try{
            var bytes=await response.Content.ReadAsByteArrayAsync(ct).ConfigureAwait(false);
            if(bytes.Length>2*1024*1024)throw new InvalidDataException("Injected fixture response exceeded limit.");
            ulong generation=0;
            if(metadata){using var doc=JsonDocument.Parse(bytes);generation=doc.RootElement.GetProperty("datasets").EnumerateArray().First(d=>d.GetProperty("dataset_id").GetUInt32()==1).GetProperty("generation").GetUInt64();}
            else if(bytes.Length>=28&&bytes.AsSpan(0,4).SequenceEqual("DCL3"u8)){
                for(var at=28;at+4<=bytes.Length;){var length=checked((int)BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan(at)));at+=4;if(length<28||length>bytes.Length-at)throw new InvalidDataException();
                    if(BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan(at+4))==1&&bytes[at+20]==2){generation=checked((ulong)BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(at+12)));break;}at+=length;}
            }
            if(generation!=(ulong)phase+1||Interlocked.CompareExchange(ref _held[slot],1,0)!=0)return response;
            var release=(phase==0?20:phase==1?60:100)+3;
            var remaining=release-Stopwatch.GetElapsedTime(start).TotalSeconds;
            if(remaining>0)await Task.Delay(TimeSpan.FromSeconds(remaining),ct).ConfigureAwait(false);
            lock(_evidence)_evidence.Add(new{Kind=metadata?"catalogue":"old-negative-lookup",Generation=generation,HeldAtSeconds=elapsed,ReleasedAtSeconds=Stopwatch.GetElapsedTime(start).TotalSeconds});
            return response;
        }catch{response.Dispose();throw;}
    }
}
