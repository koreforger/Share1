using Dcs.MemLib;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Microsoft.Extensions.DependencyInjection;

public sealed class DcsMemLibRegistration
{
    public Uri Endpoint{get;set;}=new("http://127.0.0.1:7196/");
    public TimeSpan Timeout{get;set;}=TimeSpan.FromSeconds(10);
    public DcsCacheOptions Cache{get;set;}=new();
    public Action<HttpClient>? ConfigureHttpClient{get;set;}
}
public static class DcsMemLibServiceExtensions
{
    public static IServiceCollection AddDcsMemLib(this IServiceCollection services,Action<DcsMemLibRegistration> configure)
    {
        var options=new DcsMemLibRegistration();configure(options);
        services.AddHttpClient("Dcs.MemLib",client=>options.ConfigureHttpClient?.Invoke(client));
        services.TryAddSingleton(sp=>new DcsCacheClient(sp.GetRequiredService<IHttpClientFactory>().CreateClient("Dcs.MemLib"),options.Endpoint,options.Timeout,options.Cache,disposeHttpClient:true));
        services.TryAddSingleton<ILookupBatchFactory>(sp=>sp.GetRequiredService<DcsCacheClient>());
        foreach(var binding in DatasetServiceBindings.All)services.TryAddSingleton(binding.ServiceType,sp=>binding.Resolve(sp.GetRequiredService<DcsCacheClient>()));
        return services;
    }
}
