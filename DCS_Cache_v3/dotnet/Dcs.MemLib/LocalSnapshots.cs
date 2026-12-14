using System.Buffers.Binary;
using System.IO.MemoryMappedFiles;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Dcs.MemLib;

public enum CacheAccessMode { RemoteOnly, LocalOnly, Auto }
public sealed record NegativeCacheDatasetPolicy
{
    public int? Capacity { get; init; }
    public long? MaxEstimatedBytes { get; init; }
    public TimeSpan? Ttl { get; init; }
    public TimeSpan? MaxMetadataAge { get; init; }
}
public sealed record DcsCacheOptions
{
    public bool EnableTelemetry { get; init; }
    public CacheAccessMode Mode { get; init; } = CacheAccessMode.RemoteOnly;
    public string? LocalSnapshotRoot { get; init; }
    public TimeSpan ManifestPollInterval { get; init; } = TimeSpan.FromSeconds(1);
    public bool EnableNegativeCache { get; init; }
    public int NegativeCacheCapacityPerDataset { get; init; } = 100_000;
    public int GlobalNegativeCacheCapacity { get; init; } = 300_000;
    public long NegativeCacheMaxEstimatedBytesPerDataset { get; init; } = 64L*1024*1024;
    public long GlobalNegativeCacheMaxEstimatedBytes { get; init; } = 192L*1024*1024;
    public IReadOnlyDictionary<uint,NegativeCacheDatasetPolicy> NegativeCachePolicies { get; init; } = new Dictionary<uint,NegativeCacheDatasetPolicy>();
    public TimeSpan NegativeCacheTtl { get; init; } = TimeSpan.FromMinutes(5);
    public TimeSpan MaxMetadataAge { get; init; } = TimeSpan.FromSeconds(30);
    public TimeSpan CataloguePollInterval { get; init; } = TimeSpan.FromSeconds(5);
    public bool UseBinaryProtocol { get; init; }
    public string? ExpectedClusterId{get;init;}
    // Tests control elapsed cache time without sleeping through production TTLs.
    internal TimeProvider NegativeCacheClock { get; init; } = TimeProvider.System;
}
public sealed class DcsDatasetUnavailableException(string message) : Exception(message);
public sealed class DcsSnapshotCorruptException(string message) : Exception(message);
public sealed class DcsSchemaMismatchException(string message) : Exception(message);

internal sealed record SnapshotManifest(
    [property: JsonPropertyName("version")] int Version,
    [property: JsonPropertyName("cluster_id")] string ClusterId,
    [property: JsonPropertyName("snapshots")] SnapshotMetadata[] Snapshots);
internal sealed record SnapshotMetadata(
    [property: JsonPropertyName("dataset_id")] uint DatasetId,
    [property: JsonPropertyName("schema_version")] uint SchemaVersion,
    [property: JsonPropertyName("generation")] ulong Generation,
    [property: JsonPropertyName("epoch")] ulong Epoch,
    [property: JsonPropertyName("created_unix_ms")] ulong CreatedUnixMs,
    [property: JsonPropertyName("record_count")] ulong RecordCount,
    [property: JsonPropertyName("byte_length")] ulong ByteLength,
    [property: JsonPropertyName("sha256")] string Sha256,
    [property: JsonPropertyName("file")] string File,
    [property: JsonPropertyName("source_read_unix_ms")] ulong SourceReadUnixMs=0,
    [property: JsonPropertyName("layout_fingerprint")] string? LayoutFingerprint=null);

internal sealed unsafe class MappedSnapshot : IDisposable
{
    private readonly MemoryMappedFile _mapping;
    private readonly MemoryMappedViewAccessor? _view;
    private int _owners=1;
    private byte* _pointer;
    public SnapshotMetadata Metadata { get; }
    private readonly int _count;
    public MappedSnapshot(string root, SnapshotMetadata metadata)
    {
        Metadata = metadata;
        if (metadata.File is null || metadata.File.Length is 0 or >255 || metadata.File.Any(char.IsControl) || metadata.File.IndexOfAny(['/', '\\', ':']) >= 0 || metadata.File is "." or "..") throw new DcsSnapshotCorruptException("Invalid snapshot path.");
        var descriptor = DatasetContracts.Find(metadata.DatasetId);
        var decoder=descriptor?.Decoder(metadata.SchemaVersion);
        if (descriptor is null || decoder is null || metadata.Generation is 0 or > long.MaxValue || metadata.Epoch is 0 or >long.MaxValue || metadata.RecordCount > int.MaxValue) throw new DcsSchemaMismatchException("Unsupported snapshot identity/schema.");
        if(metadata.LayoutFingerprint is {}fingerprint?!fingerprint.Equals(decoder.LayoutFingerprint,StringComparison.OrdinalIgnoreCase):!decoder.AllowLegacyWithoutFingerprint)throw new DcsSchemaMismatchException("Snapshot layout fingerprint does not match a supported decoder.");
        if(metadata.Sha256 is null||metadata.Sha256.Length!=64||metadata.CreatedUnixMs>253402300799999||metadata.SourceReadUnixMs>253402300799999)throw new DcsSnapshotCorruptException("Invalid snapshot hash/timestamp metadata.");
        var path = Path.Combine(root, metadata.File);
        using (var input = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read | FileShare.Delete))
        {
            if ((ulong)input.Length != metadata.ByteLength || input.Length < 128) throw new DcsSnapshotCorruptException("Invalid snapshot length.");
            Span<byte> header = stackalloc byte[128]; input.ReadExactly(header);
            var recordedHash = Convert.ToHexString(header.Slice(88,32));
            header.Slice(88,32).Clear();
            using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256); hash.AppendData(header);
            var buffer = new byte[1024*1024]; int read;
            while ((read = input.Read(buffer)) > 0) hash.AppendData(buffer,0,read);
            var actual = Convert.ToHexString(hash.GetHashAndReset());
            if (!actual.Equals(metadata.Sha256, StringComparison.OrdinalIgnoreCase) || !actual.Equals(recordedHash, StringComparison.OrdinalIgnoreCase)) throw new DcsSnapshotCorruptException("Snapshot hash mismatch.");
            var keyStride = (ulong)descriptor.KeyStride;
            var valueStride = (ulong)descriptor.ValueStride;
            var keyLength = checked(metadata.RecordCount * keyStride);
            var valueLength = descriptor.Kind=="string_set" ? checked(metadata.ByteLength-128-keyLength) : checked(metadata.RecordCount * valueStride);
            if(descriptor.Kind=="string_set"&&valueLength>checked(metadata.RecordCount*512))throw new DcsSnapshotCorruptException("Invalid string pool size.");
            if (!header[..8].SequenceEqual("MMCACHE\0"u8) || BinaryPrimitives.ReadUInt16LittleEndian(header[8..]) != 3 || BinaryPrimitives.ReadUInt16LittleEndian(header[10..]) != 128
                || U32(header,12) != metadata.DatasetId || U32(header,16) != metadata.SchemaVersion || header[23] != 1
                || header[20] != descriptor.SnapshotKind || header[21] != descriptor.KeyEncoding || header[22] != descriptor.ValueEncoding
                || U64(header,24) != metadata.Generation || U64(header,32) != metadata.Epoch || U64(header,40) != metadata.CreatedUnixMs || U64(header,48) != metadata.RecordCount
                || U64(header,56) != 128 || U64(header,64) != keyLength || U64(header,72) != 128+keyLength || U64(header,80) != valueLength
                || U32(header,120) != keyStride || U32(header,124) != valueStride || checked(128+keyLength+valueLength) != metadata.ByteLength) throw new DcsSnapshotCorruptException("Invalid snapshot header.");
        }
        var stream = new FileStream(path,FileMode.Open,FileAccess.Read,FileShare.Read|FileShare.Delete);
        try { _mapping=MemoryMappedFile.CreateFromFile(stream,null,0,MemoryMappedFileAccess.Read,HandleInheritability.None,leaveOpen:false); }
        catch { stream.Dispose(); throw; }
        try {
            _view=_mapping.CreateViewAccessor(0,0,MemoryMappedFileAccess.Read);
            _view.SafeMemoryMappedViewHandle.AcquirePointer(ref _pointer); _pointer+=_view.PointerOffset;
            _count=(int)metadata.RecordCount;
            ValidateRecords();
        } catch { Dispose(); throw; }
    }
    private static uint U32(ReadOnlySpan<byte> b,int at)=>BinaryPrimitives.ReadUInt32LittleEndian(b[at..]);
    private static ulong U64(ReadOnlySpan<byte> b,int at)=>BinaryPrimitives.ReadUInt64LittleEndian(b[at..]);
    private ReadOnlySpan<byte> Bytes(long offset,int length)=>new(_pointer+offset,length);
    private long Key(int i)=>BinaryPrimitives.ReadInt64LittleEndian(Bytes(128L+i*8L,8));
    private double Number(long offset)=>BinaryPrimitives.ReadDoubleLittleEndian(Bytes(offset,8));
    private void ValidateRecords()
    {
        var descriptor=DatasetContracts.Find(Metadata.DatasetId)!;
        if(descriptor.Kind=="string_set"){
            var offset=checked(128L+_count*16L);ReadOnlySpan<byte> previous=[];
            for(var i=0;i<_count;i++){
                var entry=Bytes(128L+i*16L,16);var start=U64(entry,0);var length=U32(entry,8);
                if(start!=(ulong)offset||length is 0 or >512||U32(entry,12)!=0||(ulong)offset+length>Metadata.ByteLength)throw new DcsSnapshotCorruptException("Invalid string index bounds.");
                var key=Bytes(offset,(int)length);StringKeys.ValidateCanonical(key);
                if(i>0&&previous.SequenceCompareTo(key)>=0)throw new DcsSnapshotCorruptException("Unordered/duplicate string keys.");
                previous=key;offset+=length;
            }
            if((ulong)offset!=Metadata.ByteLength)throw new DcsSnapshotCorruptException("Unreferenced string pool bytes.");return;
        }
        if(descriptor.KeyEncoding==2){for(var i=1;i<_count;i++)if(Bytes(128L+(i-1)*16L,16).SequenceCompareTo(Bytes(128L+i*16L,16))>=0)throw new DcsSnapshotCorruptException("Unordered GUID keys.");return;}
        if (descriptor.SnapshotKind != 4) {
            for(var i=0;i<_count;i++) {
                if(i>0&&Key(i-1)>=Key(i))throw new DcsSnapshotCorruptException("Unordered snapshot keys.");
                if(descriptor.ValueStride>0){var stride=checked((int)descriptor.ValueStride);DatasetValueCodecs.ValidateBinary(Metadata.DatasetId,Bytes(128L+_count*8L+i*(long)stride,stride));}
            }
            return;
        }
        for(var i=0;i<_count;i++)
        {
            var at=128L+i*24L;var lat=Number(at);var lon=Number(at+8);
            ValidateCoordinates(lat,lon);
            if(_pointer[at+16]>1 || Bytes(at+17,7).IndexOfAnyExcept((byte)0)>=0) throw new DcsSnapshotCorruptException("Invalid geo key padding.");
            if(i>0 && CompareGeo(i-1,lat,lon,_pointer[at+16]!=0)>=0) throw new DcsSnapshotCorruptException("Unordered geo keys.");
        }
        ValidateKd(0,_count,0,new(-1.000000001,-1.000000001,-1.000000001),new(1.000000001,1.000000001,1.000000001));
    }
    private readonly record struct Bounds(double X,double Y,double Z)
    {
        public double Get(int axis)=>axis switch{0=>X,1=>Y,_=>Z};
        public Bounds Set(int axis,double value)=>axis switch{0=>this with{X=value},1=>this with{Y=value},_=>this with{Z=value}};
    }
    private void ValidateKd(int low,int high,int depth,Bounds lower,Bounds upper)
    {
        if(low>=high)return;var mid=low+(high-low)/2;var at=128L+_count*24L+mid*24L;var norm=0.0;
        for(var a=0;a<3;a++){var value=Number(at+a*8);if(!double.IsFinite(value)||value<lower.Get(a)||value>upper.Get(a))throw new DcsSnapshotCorruptException("Invalid spatial index.");norm+=value*value;}
        if(Math.Abs(norm-1)>1e-8)throw new DcsSnapshotCorruptException("Invalid spatial point.");
        var axis=depth%3;var boundary=Number(at+axis*8);var left=upper.Set(axis,boundary);var right=lower.Set(axis,boundary);
        ValidateKd(low,mid,depth+1,lower,left);ValidateKd(mid+1,high,depth+1,right,upper);
    }
    public int Find(long key)
    {
        var low=0;var high=_count;while(low<high){var mid=low+(high-low)/2;var value=Key(mid);if(value<key)low=mid+1;else if(value>key)high=mid;else return mid;}return -1;
    }
    public int Find(Guid key){
        Span<byte> canonical=stackalloc byte[16];key.TryWriteBytes(canonical,bigEndian:true,out _);
        var low=0;var high=_count;while(low<high){var mid=low+(high-low)/2;var comparison=Bytes(128L+mid*16L,16).SequenceCompareTo(canonical);if(comparison<0)low=mid+1;else if(comparison>0)high=mid;else return mid;}return -1;
    }
    public int Find(string key){
        Span<byte> buffer=stackalloc byte[512];var canonical=buffer[..StringKeys.Encode(key,buffer)];
        var low=0;var high=_count;while(low<high){var mid=low+(high-low)/2;var entry=Bytes(128L+mid*16L,16);var comparison=Bytes((long)U64(entry,0),(int)U32(entry,8)).SequenceCompareTo(canonical);if(comparison<0)low=mid+1;else if(comparison>0)high=mid;else return mid;}return -1;
    }
    public object? Fetch(long key) { var index=Find(key);if(index<0)return null;var stride=checked((int)DatasetContracts.Find(Metadata.DatasetId)!.ValueStride);return DatasetValueCodecs.DecodeBinary(Metadata.DatasetId,Bytes(128L+_count*8L+index*(long)stride,stride)); }
    private int CompareGeo(int index,double latitude,double longitude,bool accurate)
    {
        var at=128L+index*24L;var cmp=Number(at).CompareTo(latitude);if(cmp!=0)return cmp;cmp=Number(at+8).CompareTo(longitude);return cmp!=0?cmp:(_pointer[at+16]!=0).CompareTo(accurate);
    }
    internal bool GeoExists(double latitude,double longitude,bool accurate)
    {
        Canonical(ref latitude,ref longitude);var low=0;var high=_count;while(low<high){var mid=low+(high-low)/2;var cmp=CompareGeo(mid,latitude,longitude,accurate);if(cmp<0)low=mid+1;else if(cmp>0)high=mid;else return true;}return false;
    }
    private bool SearchKd(int low,int high,int depth,double x,double y,double z,double radius)
    {
        if(low>=high)return false;var mid=low+(high-low)/2;var at=128L+_count*24L+mid*24L;var dx=x-Number(at);var dy=y-Number(at+8);var dz=z-Number(at+16);
        if(dx*dx+dy*dy+dz*dz<=radius)return true;var delta=(depth%3) switch{0=>dx,1=>dy,_=>dz};
        if(delta<0)return SearchKd(low,mid,depth+1,x,y,z,radius)||delta*delta<=radius&&SearchKd(mid+1,high,depth+1,x,y,z,radius);
        return SearchKd(mid+1,high,depth+1,x,y,z,radius)||delta*delta<=radius&&SearchKd(low,mid,depth+1,x,y,z,radius);
    }
    internal static string? CoordinateError(double lat,double lon)=>!double.IsFinite(lat)||!double.IsFinite(lon)||lat is < -90 or >90||lon is < -180 or >180?"Invalid coordinates.":null;
    internal static void ValidateCoordinates(double lat,double lon){if(CoordinateError(lat,lon)is{}error)throw new DcsLookupException(error);}
    private static void Canonical(ref double lat,ref double lon){ValidateCoordinates(lat,lon);if(lat==0)lat=0;if(lon==0)lon=0;if(lon==180)lon=-180;if(Math.Abs(lat)==90)lon=0;}
    public LookupWireResult Lookup(LookupOperation operation)
    {
        bool found;object? value=null;string? error=null;
        try
        {
            if(operation.TryGetInt64Key(out var key))found=operation.ReturnsValue?(value=Fetch(key)) is not null:Find(key)>=0;
            else if(operation.TryGetGuidKey(out var guid))found=Find(guid)>=0;
            else if(operation.TryGetStringKey(out var text))found=Find(text)>=0;
            else found=operation.MatchSpatial(this);
        }catch(DcsLookupException ex){found=false;error=ex.Message;}
        return new(){DatasetId=operation.DatasetId,Generation=Metadata.Generation,Status=error is not null?LookupStatus.InvalidKey:found?LookupStatus.Found:LookupStatus.NotFound,Value=value,Error=error,Transport="mmap",SourceReadUnixMs=Metadata.SourceReadUnixMs,SnapshotCreatedUnixMs=Metadata.CreatedUnixMs};
    }
    internal bool Close(double lat,double lon,double distance)
    {
        Canonical(ref lat,ref lon);if(!double.IsFinite(distance)||distance<0)throw new DcsLookupException("Distance must be nonnegative and finite.");
        if(distance==0)return GeoExists(lat,lon,true)||GeoExists(lat,lon,false);
        if(distance>=Math.PI*6371008.8)return _count>0;
        lat*=Math.PI/180;lon*=Math.PI/180;var chord=2*Math.Sin(Math.Min(distance/6371008.8,Math.PI)/2);
        return SearchKd(0,_count,0,Math.Cos(lat)*Math.Cos(lon),Math.Cos(lat)*Math.Sin(lon),Math.Sin(lat),chord*chord);
    }
    internal MappedSnapshot Retain(){
        var owners=Volatile.Read(ref _owners);
        while(owners>0){if(owners==int.MaxValue)throw new InvalidOperationException("Too many snapshot owners.");var observed=Interlocked.CompareExchange(ref _owners,owners+1,owners);if(observed==owners)return this;owners=observed;}
        throw new ObjectDisposedException(nameof(MappedSnapshot));
    }
    public void Dispose(){if(Interlocked.Decrement(ref _owners)!=0)return;if(_pointer!=null){_view!.SafeMemoryMappedViewHandle.ReleasePointer();_pointer=null;}_view?.Dispose();_mapping.Dispose();}
}

internal sealed partial class LocalSnapshots : IDisposable
{
    internal sealed class Set(MappedSnapshot?[] snapshots,bool[]? unavailable=null){public MappedSnapshot?[] Snapshots=snapshots;public bool[] AvailabilityUnknown=unavailable??new bool[DatasetContracts.Count];public int References=1;public void Dispose(){foreach(var s in Snapshots)s?.Dispose();}}
    private readonly object _gate=new();private readonly string _root;private readonly CancellationTokenSource _stop=new();private Set? _active;
    private readonly ulong[] _highWater=new ulong[DatasetContracts.Count];private string? _cluster;private string? _fingerprint;private bool _disposed;
    public string? LastError{get;private set;}
    public long MappedBytes{get{lock(_gate)return _active?.Snapshots.Sum(s=>checked((long)(s?.Metadata.ByteLength??0)))??0;}}
    public ulong Generation(uint id)=>Volatile.Read(ref _highWater[DatasetContracts.RequireIndex(id)]);
    public string? ClusterId{get{lock(_gate)return _cluster;}}
    public LocalSnapshots(string root,TimeSpan poll){_root=Path.GetFullPath(root);Refresh();_ = Task.Run(async()=>{using var timer=new PeriodicTimer(poll);try{while(await timer.WaitForNextTickAsync(_stop.Token))Refresh();}catch(OperationCanceledException)when(_stop.IsCancellationRequested){}});}
    public Lease Acquire()
    {
        lock(_gate){ObjectDisposedException.ThrowIf(_disposed,this);if(_active is null)throw new DcsDatasetUnavailableException(LastError??"No validated local snapshots.");_active.References++;return new Lease(this,_active);}
    }
    internal readonly ref struct Lease
    {
        private readonly LocalSnapshots _owner;private readonly Set _set;
        internal Lease(LocalSnapshots owner,Set set){_owner=owner;_set=set;}
        public MappedSnapshot Snapshot(uint id)=>_set.Snapshots[DatasetContracts.RequireIndex(id)]??throw new DcsDatasetUnavailableException("Dataset unavailable locally.");
        public LookupWireResult Lookup(LookupOperation operation){var result=Snapshot(operation.DatasetId).Lookup(operation);var index=DatasetContracts.RequireIndex(operation.DatasetId);if(result.Generation<Volatile.Read(ref _owner._highWater[index]))result.Stale=true;if(_set.AvailabilityUnknown[index]){result.Stale=true;result.FreshnessUnknown=true;}return result;}
        public void Dispose(){var dispose=false;lock(_owner._gate){dispose=--_set.References==0;}if(dispose)_set.Dispose();}
    }
    public void Dispose(){Set? retire;var dispose=false;lock(_gate){if(_disposed)return;_disposed=true;_stop.Cancel();retire=_active;_active=null;if(retire is not null)dispose=--retire.References==0;}if(dispose)retire!.Dispose();}
}
