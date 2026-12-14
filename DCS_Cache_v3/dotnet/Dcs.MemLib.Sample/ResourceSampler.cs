using System.Diagnostics;
using System.Runtime.InteropServices;

namespace Dcs.Cache.ConsoleApp;

public sealed class ResourceSampler : IDisposable
{
    private readonly Process _client=Process.GetCurrentProcess();private readonly Process? _server;
    private readonly TimeSpan _clientCpu,_serverCpu;
    private readonly long _allocated=GC.GetTotalAllocatedBytes(),_start=Stopwatch.GetTimestamp();
    private readonly int[] _collections=[GC.CollectionCount(0),GC.CollectionCount(1),GC.CollectionCount(2)];
    private long _clientPeak,_serverPeak,_clientPrivatePeak,_serverPrivatePeak,_clientPrivateStart,_serverPrivateStart;
    private long _clientPrivateEnd,_serverPrivateEnd;private string? _serverError;
    private ulong? _minAvailable;private readonly List<MemorySample> _samples=[];private int _stride=1,_sampleNumber;
    public sealed record MemorySample(double Seconds,long ClientWorkingSetBytes,long ClientPrivateBytes,long ClientVirtualBytes,long ManagedHeapBytes,long AllocatedBytes,long? ServerWorkingSetBytes,long? ServerPrivateBytes,ulong? HostAvailableBytes);
    public ResourceSampler(int? serverPid)
    {
        _clientCpu=_client.TotalProcessorTime;
        if(serverPid is int pid){_server=Process.GetProcessById(pid);_serverCpu=_server.TotalProcessorTime;}
        Sample();_clientPrivateStart=_clientPrivateEnd;_serverPrivateStart=_serverPrivateEnd;
    }
    private void Sample()
    {
        _client.Refresh();_clientPeak=Math.Max(_clientPeak,_client.WorkingSet64);_clientPrivateEnd=_client.PrivateMemorySize64;_clientPrivatePeak=Math.Max(_clientPrivatePeak,_clientPrivateEnd);
        long? serverWorking=null,serverPrivate=null;
        if(_server is not null&&_serverError is null)
        {
            try{_server.Refresh();serverWorking=_server.WorkingSet64;serverPrivate=_server.PrivateMemorySize64;_serverPrivateEnd=serverPrivate.Value;_serverPeak=Math.Max(_serverPeak,serverWorking.Value);_serverPrivatePeak=Math.Max(_serverPrivatePeak,serverPrivate.Value);if(_server.HasExited)_serverError="server_exited";}
            catch(Exception ex)when(ex is InvalidOperationException or System.ComponentModel.Win32Exception){_serverError=ex.GetType().Name;}
        }
        var host=HostMemory.Read();if(host is not null)_minAvailable=_minAvailable is null?host.AvailableBytes:Math.Min(_minAvailable.Value,host.AvailableBytes);
        if(_sampleNumber++%_stride==0)_samples.Add(new(Stopwatch.GetElapsedTime(_start).TotalSeconds,_client.WorkingSet64,_clientPrivateEnd,_client.VirtualMemorySize64,GC.GetTotalMemory(false),GC.GetTotalAllocatedBytes()-_allocated,serverWorking,serverPrivate,host?.AvailableBytes));
        if(_samples.Count>=4096){for(var i=_samples.Count-2;i>=0;i-=2)_samples.RemoveAt(i);_stride*=2;}
    }
    public async Task MonitorAsync(CancellationToken ct){try{while(true){await Task.Delay(250,ct);Sample();}}catch(OperationCanceledException)when(ct.IsCancellationRequested){}}
    public object Finish(double seconds)
    {
        Sample();double? serverCpu=null;
        if(_server is not null&&_serverError is null){try{serverCpu=(_server.TotalProcessorTime-_serverCpu).TotalSeconds;}catch(Exception ex)when(ex is InvalidOperationException or System.ComponentModel.Win32Exception){_serverError=ex.GetType().Name;}}
        var host=HostMemory.Read();
        return new{
            ClientCpuSeconds=(_client.TotalProcessorTime-_clientCpu).TotalSeconds,ClientCpuCoreEquivalents=(_client.TotalProcessorTime-_clientCpu).TotalSeconds/seconds,
            ClientSampledPeakWorkingSetBytes=_clientPeak,ClientSampledPeakPrivateBytes=_clientPrivatePeak,ClientPrivateStartBytes=_clientPrivateStart,ClientPrivateEndBytes=_clientPrivateEnd,ClientPrivateGrowthBytes=_clientPrivateEnd-_clientPrivateStart,
            ClientAllocatedBytes=GC.GetTotalAllocatedBytes()-_allocated,ManagedHeapBytes=GC.GetTotalMemory(false),ManagedHeapCommittedBytes=GC.GetGCMemoryInfo().TotalCommittedBytes,
            ClientGen0Collections=GC.CollectionCount(0)-_collections[0],ClientGen1Collections=GC.CollectionCount(1)-_collections[1],ClientGen2Collections=GC.CollectionCount(2)-_collections[2],
            ServerCpuSeconds=serverCpu,ServerCpuCoreEquivalents=serverCpu/seconds,ServerSampledPeakWorkingSetBytes=_server is not null?_serverPeak:(long?)null,
            ServerSampledPeakPrivateBytes=_server is not null?_serverPrivatePeak:(long?)null,ServerPrivateStartBytes=_server is not null?_serverPrivateStart:(long?)null,ServerPrivateEndBytes=_server is not null?_serverPrivateEnd:(long?)null,ServerPrivateGrowthBytes=_server is not null?_serverPrivateEnd-_serverPrivateStart:(long?)null,
            HostTotalPhysicalBytes=host?.TotalBytes,HostMinimumAvailablePhysicalBytes=_minAvailable,MemoryPressure=host is null?"unknown":_minAvailable<host.TotalBytes/10?"high-available-below-10-percent":"no-observed-host-pressure",
            ServerResourceError=_serverError,SamplingIntervalMs=250,RetainedSampleStride=_stride,MemorySamples=_samples.ToArray()
        };
    }
    public void Dispose(){_client.Dispose();_server?.Dispose();}
}

public sealed record HostMemory(ulong TotalBytes,ulong AvailableBytes)
{
    [StructLayout(LayoutKind.Sequential)]private struct MemoryStatus{public uint Length,Load;public ulong TotalPhys,AvailPhys,TotalPageFile,AvailPageFile,TotalVirtual,AvailVirtual,AvailExtendedVirtual;}
    [DllImport("kernel32.dll",SetLastError=true)][return:MarshalAs(UnmanagedType.Bool)]private static extern bool GlobalMemoryStatusEx(ref MemoryStatus status);
    public static HostMemory? Read()
    {
        if(OperatingSystem.IsWindows()){var m=new MemoryStatus{Length=(uint)Marshal.SizeOf<MemoryStatus>()};return GlobalMemoryStatusEx(ref m)?new(m.TotalPhys,m.AvailPhys):null;}
        if(OperatingSystem.IsLinux()){try{var lines=File.ReadAllLines("/proc/meminfo");ulong Get(string key)=>ulong.Parse(lines.First(l=>l.StartsWith(key,StringComparison.Ordinal)).Split(' ',StringSplitOptions.RemoveEmptyEntries)[1])*1024;return new(Get("MemTotal:"),Get("MemAvailable:"));}catch(IOException){return null;}}
        return null;
    }
}
