using System.Diagnostics.Metrics;
using System.Net;
using System.Runtime.CompilerServices;
using System.Text;
using Dcs.MemLib;

internal static class TelemetryTests
{
    private static void Check(bool value,string message){if(!value)throw new Exception(message);}
    internal static void Register(Action<string,Func<Task>> test)
    {
        test("opt-in metrics record bounded transport tags and remove disposed clients",async()=>{
            long requests=0,instances=-1;var durations=new List<string>();
            using var listener=new MeterListener();
            listener.InstrumentPublished=(instrument,l)=>{if(instrument.Meter.Name=="Dcs.MemLib")l.EnableMeasurementEvents(instrument);};
            listener.SetMeasurementEventCallback<long>((instrument,value,_,_)=>{
                if(instrument.Name=="dcs.client.http.lookup_requests")requests+=value;
                if(instrument.Name=="dcs.client.instances")instances=value;
            });
            listener.SetMeasurementEventCallback<double>((instrument,_,tags,_)=>{
                if(instrument.Name!="dcs.client.lookup.duration")return;
                foreach(var tag in tags){Check(tag.Key=="transport","Unexpected metric label.");durations.Add((string)tag.Value!);}
            });
            listener.Start();
            using var http=new HttpClient(new Handler());
            using(var client=new DcsCacheClient(http,new Uri("http://localhost/private-identity/"),options:new(){EnableTelemetry=true})){
                Check(await client.WealthClients.ExistsAsync(987654321),"Expected fixture presence.");
                listener.RecordObservableInstruments();
                Check(instances==1,"Enabled client must be observed.");
            }
            listener.RecordObservableInstruments();
            Check(instances==0,"Disposed client must leave observable registry.");
            Check(requests==1&&durations.SequenceEqual(["rest-json"]),"Expected exactly one measured REST execution.");
            using(var disabled=new DcsCacheClient(http,new Uri("http://localhost/"))){
                await disabled.WealthClients.ExistsAsync(987654321);
            }
            Check(requests==1&&durations.Count==1,"Disabled telemetry must not record requests or durations.");
            var weak=UnownedClient(http);
            for(var i=0;i<5&&weak.IsAlive;i++){GC.Collect();GC.WaitForPendingFinalizers();GC.Collect();}
            listener.RecordObservableInstruments();
            Check(!weak.IsAlive&&instances==0,"Metric callbacks must not retain abandoned clients.");
        });
    }
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference UnownedClient(HttpClient http)=>new(new DcsCacheClient(http,new Uri("http://localhost/"),options:new(){EnableTelemetry=true}));
    private sealed class Handler:HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request,CancellationToken cancellationToken){
            var response=new HttpResponseMessage(HttpStatusCode.OK){Content=new StringContent("""{"results":[{"dataset_id":1,"generation":1,"status":"found","value":null,"error":null}]}""",Encoding.UTF8,"application/json")};
            response.Headers.Add("X-Dcs-Cluster-Id","test-cluster");return Task.FromResult(response);
        }
    }
}
