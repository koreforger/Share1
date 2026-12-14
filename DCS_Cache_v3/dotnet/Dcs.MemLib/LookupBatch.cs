using System.Runtime.ExceptionServices;

namespace Dcs.MemLib;
public interface ILookupBatchFactory{LookupBatch CreateBatch();}

public sealed class LookupHandle<T> : IPendingLookup
{
    private readonly object _gate = new();
    private readonly Func<LookupWireResult, T> _convert;
    private LookupOutcome<T>? _result;
    private Exception? _failure;
    private bool _completed;
    internal LookupHandle(Func<LookupWireResult, T> convert) => _convert = convert;
    public bool IsCompleted { get { lock (_gate) return _completed; } }
    public Exception? Failure { get { lock (_gate) return _failure; } }
    public LookupOutcome<T> Result
    {
        get
        {
            lock (_gate)
            {
                if (!_completed) throw new InvalidOperationException("Lookup has not completed.");
                if (_failure is not null) ExceptionDispatchInfo.Capture(_failure).Throw();
                return _result!;
            }
        }
    }
    public T Value => Result.Value;
    public bool Found => Result.Found;
    void IPendingLookup.Complete(LookupWireResult result)
    {
        lock (_gate) { _result = new(result, _convert(result)); _completed = true; }
    }
    void IPendingLookup.Fail(Exception failure)
    {
        lock (_gate) { _failure = failure; _completed = true; }
    }
}

internal interface IPendingLookup
{
    void Complete(LookupWireResult result);
    void Fail(Exception failure);
}
internal sealed class PartialBatchFailure(Exception failure,LookupWireResult[] partial):Exception("Mixed batch transport failed.",failure){public LookupWireResult[] Partial{get;}=partial;}

// Builders are single-use and not thread-safe. Completed handles can be read concurrently.
public sealed partial class LookupBatch
{
    private readonly DcsCacheClient _client;
    private readonly List<LookupOperation> _operations = [];
    private readonly List<IPendingLookup> _handles = [];
    private bool _submitted;
    internal LookupBatch(DcsCacheClient client) { _client = client; InitializeDatasets(); }

    internal LookupHandle<T> Add<T>(LookupOperation operation, Func<LookupWireResult, T> convert)
    {
        if (_submitted) throw new InvalidOperationException("Batch has already been submitted.");
        if (_operations.Count == DcsCacheClient.MaxBatchOperations) throw new InvalidOperationException("Batch is full.");
        var handle = new LookupHandle<T>(convert);
        _operations.Add(operation);
        _handles.Add(handle);
        return handle;
    }

    public Task SubmitAsync(CancellationToken cancellationToken = default)
    {
        if (_submitted) throw new InvalidOperationException("Batch has already been submitted.");
        if (_operations.Count == 0) throw new InvalidOperationException("Cannot submit an empty batch.");
        _submitted = true;
        return SubmitCoreAsync(cancellationToken);
    }

    private async Task SubmitCoreAsync(CancellationToken cancellationToken)
    {
        try
        {
            var results = await _client.ExecuteBatchAsync(_operations.ToArray(), cancellationToken).ConfigureAwait(false);
            for (var i = 0; i < results.Length; i++) _handles[i].Complete(results[i]);
        }
        catch(PartialBatchFailure partial)
        {
            var failure=partial.InnerException!;
            for(var i=0;i<_handles.Count;i++){if(partial.Partial[i]is{}result)_handles[i].Complete(result);else _handles[i].Fail(failure);}
            ExceptionDispatchInfo.Capture(failure).Throw();throw;
        }
        catch (Exception ex)
        {
            foreach (var handle in _handles) handle.Fail(ex);
            throw;
        }
    }
}
