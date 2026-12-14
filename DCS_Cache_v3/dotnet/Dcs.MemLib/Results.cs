using System.Net;
using System.Text.Json.Serialization;

namespace Dcs.MemLib;

public enum LookupStatus { Found, NotFound, InvalidKey, DatasetUnavailable, SchemaMismatch, NotAuthorised, Failed }

public sealed class DcsLookupException(string message) : Exception(message);
public sealed class DcsProtocolException(string message, Exception? inner = null) : Exception(message, inner);
public sealed class DcsTransportException(string message, HttpStatusCode? statusCode = null, Exception? inner = null)
    : Exception(message, inner)
{
    public HttpStatusCode? StatusCode { get; } = statusCode;
}

public sealed class LookupOutcome<T>
{
    private readonly T _value;
    internal LookupOutcome(LookupWireResult result, T value)
    {
        DatasetId = result.DatasetId;
        Generation = result.Generation;
        Status = result.Status;
        Error = result.Error;
        IsStale = result.Stale; MetadataVerified = !result.FreshnessUnknown; Transport = result.Transport;
        SourceReadUtc=ToTime(result.SourceReadUnixMs);SnapshotCreatedUtc=ToTime(result.SnapshotCreatedUnixMs);
        FreshnessKnown=MetadataVerified&&SourceReadUtc is {}source&&source<=DateTimeOffset.UtcNow;
        _value = value;
    }
    public uint DatasetId { get; }
    public ulong Generation { get; }
    public LookupStatus Status { get; }
    public string? Error { get; }
    public bool Found { get { EnsureUsable(); return Status == LookupStatus.Found; } }
    // Authority verification and source read time are separate freshness signals.
    public bool FreshnessKnown { get; }
    public bool IsStale { get; }
    public bool MetadataVerified{get;}
    public DateTimeOffset? SourceReadUtc{get;}
    public DateTimeOffset? SnapshotCreatedUtc{get;}
    public double? SourceAgeMs{get{var now=DateTimeOffset.UtcNow;return SourceReadUtc is {}time&&time<=now?(now-time).TotalMilliseconds:null;}}
    private static DateTimeOffset? ToTime(ulong? milliseconds)=>milliseconds is >0 and <=253402300799999?DateTimeOffset.FromUnixTimeMilliseconds((long)milliseconds.Value):null;
    public string Transport { get; }
    public T Value { get { EnsureUsable(); return _value; } }
    private void EnsureUsable()
    {
        if(Status is LookupStatus.Found or LookupStatus.NotFound)return;
        throw Status switch { LookupStatus.DatasetUnavailable=>new DcsDatasetUnavailableException(Error??"Dataset unavailable."),LookupStatus.SchemaMismatch=>new DcsSchemaMismatchException(Error??"Schema mismatch."),_=>new DcsLookupException(Error??Status.ToString()) };
    }
}

internal sealed class LookupWireResult
{
    [JsonRequired, JsonPropertyName("dataset_id")] public uint DatasetId { get; init; }
    [JsonRequired, JsonPropertyName("generation")] public ulong Generation { get; init; }
    [JsonRequired, JsonPropertyName("status")] public LookupStatus Status { get; init; }
    [JsonRequired, JsonPropertyName("value")] public object? Value { get; set; }
    internal T? ValueAs<T>() where T:class => Value is null ? null : Value as T ?? throw new DcsProtocolException("Value record does not match the generated binding.");
    [JsonRequired, JsonPropertyName("error")] public string? Error { get; init; }
    [JsonPropertyName("stale")] public bool Stale { get; set; }
    [JsonPropertyName("freshness_unknown")] public bool FreshnessUnknown { get; set; } = true;
    [JsonIgnore] public string Transport { get; init; } = "rest";
    [JsonPropertyName("source_read_unix_ms")]public ulong? SourceReadUnixMs{get;init;}
    [JsonPropertyName("snapshot_created_unix_ms")]public ulong? SnapshotCreatedUnixMs{get;init;}
}

internal sealed class BatchWireResponse
{
    [JsonRequired, JsonPropertyName("results")] public LookupWireResult[]? Results { get; init; }
}
