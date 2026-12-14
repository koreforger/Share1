using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;

namespace Dcs.MemLib;

public sealed class DcsAdminClient
{
    private readonly HttpClient _http;private readonly Uri _base;private readonly string? _token;
    public DcsAdminClient(HttpClient http,Uri endpoint,string? bearerToken=null){_http=http;_base=new Uri(endpoint.AbsoluteUri.TrimEnd('/')+"/");_token=bearerToken;}
    public Task<JsonElement> ReloadAsync(uint dataset,string idempotencyKey,CancellationToken ct=default)=>SendAsync(HttpMethod.Post,$"v1/admin/datasets/{dataset}/reload",new{},idempotencyKey,ct);
    public Task<JsonElement> ResetAsync(uint dataset,string idempotencyKey,CancellationToken ct=default)=>SendAsync(HttpMethod.Post,$"v1/admin/datasets/{dataset}/reset",new{},idempotencyKey,ct);
    public Task<JsonElement> CreateAsync<T>(uint dataset,T payload,string idempotencyKey,CancellationToken ct=default)=>SendAsync(HttpMethod.Post,$"v1/admin/datasets/{dataset}/items",payload,idempotencyKey,ct);
    public Task<JsonElement> UpdateAsync<T>(uint dataset,T payload,string idempotencyKey,CancellationToken ct=default)=>SendAsync(HttpMethod.Put,$"v1/admin/datasets/{dataset}/items",payload,idempotencyKey,ct);
    public Task<JsonElement> DeleteAsync<T>(uint dataset,T payload,string idempotencyKey,CancellationToken ct=default)=>SendAsync(HttpMethod.Delete,$"v1/admin/datasets/{dataset}/items",payload,idempotencyKey,ct);
    public Task<JsonElement> GetOperationAsync(Guid id,CancellationToken ct=default)=>SendAsync(HttpMethod.Get,$"v1/admin/operations/{id}",new{},null,ct);
    public async Task<JsonElement> WaitForActiveAsync(Guid id,TimeSpan timeout,CancellationToken ct=default)
    {
        using var deadline=CancellationTokenSource.CreateLinkedTokenSource(ct);deadline.CancelAfter(timeout);
        while(true){var status=await GetOperationAsync(id,deadline.Token).ConfigureAwait(false);if(status.GetProperty("state").GetString()=="active")return status;await Task.Delay(250,deadline.Token).ConfigureAwait(false);}
    }
    private async Task<JsonElement> SendAsync<T>(HttpMethod method,string path,T payload,string? key,CancellationToken ct)
    {
        if(key is not null&&(string.IsNullOrWhiteSpace(key)||Encoding.UTF8.GetByteCount(key)>200))throw new ArgumentException("A stable idempotency key of 1..200 UTF-8 bytes is required.",nameof(key));
        using var deadline=CancellationTokenSource.CreateLinkedTokenSource(ct);deadline.CancelAfter(TimeSpan.FromSeconds(30));
        using var request=new HttpRequestMessage(method,new Uri(_base,path));
        if(_token is not null)request.Headers.Authorization=new AuthenticationHeaderValue("Bearer",_token);
        if(key is not null)request.Headers.Add("Idempotency-Key",key);
        if(method!=HttpMethod.Get)request.Content=new StringContent(JsonSerializer.Serialize(payload),Encoding.UTF8,"application/json");
        using var response=await _http.SendAsync(request,HttpCompletionOption.ResponseHeadersRead,deadline.Token).ConfigureAwait(false);
        if(!response.IsSuccessStatusCode)throw new DcsTransportException($"Admin request returned HTTP {(int)response.StatusCode}.",response.StatusCode);
        var bytes=await DcsCacheClient.ReadBoundedAsync(response.Content,deadline.Token).ConfigureAwait(false);
        try{using var document=JsonDocument.Parse(bytes);return document.RootElement.Clone();}catch(JsonException ex){throw new DcsProtocolException("Invalid admin response.",ex);}
    }
}
