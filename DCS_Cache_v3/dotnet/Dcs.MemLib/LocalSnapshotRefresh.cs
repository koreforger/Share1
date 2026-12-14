using System.Text.Json;

namespace Dcs.MemLib;

internal sealed partial class LocalSnapshots
{
    private static bool IsLocalFailure(Exception error) => error is IOException or UnauthorizedAccessException or JsonException
        or DcsSnapshotCorruptException or DcsSchemaMismatchException or DcsLookupException or OverflowException or ArgumentException;

    private static SnapshotManifest ParseManifest(string raw, string? expectedCluster)
    {
        var manifest = JsonSerializer.Deserialize<SnapshotManifest>(raw) ?? throw new DcsSnapshotCorruptException("Invalid manifest.");
        if (manifest.Version != 3 || manifest.Snapshots is null || manifest.Snapshots.Length > 32
            || string.IsNullOrEmpty(manifest.ClusterId) || manifest.ClusterId.Length > 200 || manifest.ClusterId.Any(char.IsControl))
            throw new DcsSnapshotCorruptException("Unsupported manifest.");
        if (expectedCluster is not null && expectedCluster != manifest.ClusterId)
            throw new DcsSchemaMismatchException("Cluster identity changed; create a new client.");
        if (manifest.Snapshots.Any(m => m is null || m.DatasetId is 0 or > int.MaxValue || m.Generation is 0 or > long.MaxValue)
            || manifest.Snapshots.Select(m => m.DatasetId).Distinct().Count() != manifest.Snapshots.Length)
            throw new DcsSnapshotCorruptException("Invalid dataset identities.");
        return manifest;
    }

    private SnapshotManifest? ReadCompatibleManifest(string name, string? cluster)
    {
        try { return ParseManifest(ReadManifestText(name), cluster); }
        catch (Exception error) when (IsLocalFailure(error)) { return null; }
    }

    private void Refresh()
    {
        var retained = new MappedSnapshot?[DatasetContracts.Count];
        Set? candidate = null;
        try
        {
            var raw = ReadManifestText("active.json");
            if (raw == _fingerprint && LastError is null) return;
            var manifest = ParseManifest(raw, _cluster);
            var previous = ReadCompatibleManifest("previous.json", manifest.ClusterId);
            var fallback = ReadCompatibleManifest("fallback.json", manifest.ClusterId);
            var cohorts=SchemaFallbacks(manifest.ClusterId).ToArray();
            lock (_gate)
            {
                if (_disposed) return;
                for (var i = 0; i < retained.Length; i++) retained[i] = _active?.Snapshots[i]?.Retain();
                foreach (var metadata in manifest.Snapshots)
                {
                    var index = DatasetContracts.IndexOf(metadata.DatasetId);if(index<0)continue;
                    _highWater[index] = Math.Max(_highWater[index], metadata.Generation);
                }
            }
            candidate = new Set(new MappedSnapshot?[DatasetContracts.Count]);
            var errors = new List<string>();
            foreach (var descriptor in DatasetContracts.All)
            {
                var index = DatasetContracts.RequireIndex(descriptor.Id);
                var metadata = manifest.Snapshots.FirstOrDefault(m => m.DatasetId == descriptor.Id);
                if (metadata is null)
                {
                    candidate.AvailabilityUnknown[index] = true;
                    errors.Add($"Dataset {descriptor.Id}: absent from the active manifest.");
                }
                else if (retained[index] is { } current && current.Metadata == metadata)
                {
                    candidate.Snapshots[index] = current;
                    retained[index] = null; // Transfer this ownership reference to the candidate.
                    continue;
                }
                else if (retained[index] is { } newer && newer.Metadata.Generation > metadata.Generation)
                {
                    candidate.AvailabilityUnknown[index] = true;
                    errors.Add($"Dataset {descriptor.Id}: retained a higher validated generation.");
                }
                else if(retained[index] is {} immutable && immutable.Metadata.Generation==metadata.Generation)
                {
                    candidate.AvailabilityUnknown[index]=true;
                    errors.Add($"Dataset {descriptor.Id}: immutable generation metadata changed.");
                }
                else
                {
                    try { candidate.Snapshots[index] = new MappedSnapshot(_root, metadata); }
                    catch (Exception error) when (IsLocalFailure(error)) { candidate.AvailabilityUnknown[index]=true;errors.Add($"Dataset {descriptor.Id}: {error.Message}"); }
                    if (candidate.Snapshots[index] is not null) continue;
                }
                // Preserve a validated in-process mapping even when its original
                // path was removed/locked. Other datasets can still advance.
                if (retained[index] is { } old)
                {
                    candidate.Snapshots[index] = old;
                    retained[index] = null;
                    continue;
                }
                var backups = new[] { previous?.Snapshots.FirstOrDefault(m => m.DatasetId == descriptor.Id), fallback?.Snapshots.FirstOrDefault(m => m.DatasetId == descriptor.Id) }.Concat(cohorts.Select(m=>m.Snapshots.FirstOrDefault(s=>s.DatasetId==descriptor.Id)))
                    .Where(m => m is not null).OrderByDescending(m => m!.Generation).DistinctBy(m => m!.File);
                foreach (var backup in backups)
                {
                    try { candidate.Snapshots[index] = new MappedSnapshot(_root, backup!); break; }
                    catch (Exception error) when (IsLocalFailure(error)) { }
                }
            }
            Set? retire;
            bool disposeRetire;
            lock (_gate)
            {
                if (_disposed) return;
                retire = _active;
                _active = candidate;
                candidate = null;
                _cluster = manifest.ClusterId;
                _fingerprint = raw;
                disposeRetire = retire is not null && --retire.References == 0;
            }
            if (disposeRetire) retire!.Dispose();
            LastError = errors.Count == 0 ? null : string.Join("; ", errors);
        }
        catch (Exception error) when (IsLocalFailure(error))
        {
            LastError = error.Message;
            InitializePrevious();
        }
        finally
        {
            candidate?.Dispose();
            foreach (var snapshot in retained) snapshot?.Dispose();
        }
    }

    private string ReadManifestText(string name)
    {
        using var stream = new FileStream(Path.Combine(_root, name), FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
        if (stream.Length > 1024 * 1024) throw new DcsSnapshotCorruptException("Manifest exceeds size limit.");
        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }

    private void InitializePrevious()
    {
        lock (_gate) { if (_active is not null || _disposed) return; }
        var previous = ReadCompatibleManifest("previous.json", _cluster);
        var cluster = _cluster ?? previous?.ClusterId;
        var fallback = ReadCompatibleManifest("fallback.json", cluster);
        cluster ??= fallback?.ClusterId;
        var cohorts=SchemaFallbacks(cluster).ToArray();
        cluster??=cohorts.FirstOrDefault()?.ClusterId;
        if (cluster is null) return;
        var manifests = new[] { previous, fallback }.Concat(cohorts).Where(m => m is not null && m.ClusterId == cluster).ToArray();
        Set? candidate = new(new MappedSnapshot?[DatasetContracts.Count], Enumerable.Repeat(true, DatasetContracts.Count).ToArray());
        try
        {
            foreach (var descriptor in DatasetContracts.All)
            {
                var index = DatasetContracts.RequireIndex(descriptor.Id);
                foreach (var metadata in manifests.SelectMany(m => m!.Snapshots).Where(m => m.DatasetId == descriptor.Id).OrderByDescending(m => m.Generation).DistinctBy(m => m.File))
                {
                    try { candidate.Snapshots[index] = new MappedSnapshot(_root, metadata); break; }
                    catch (Exception error) when (IsLocalFailure(error)) { }
                }
            }
            lock (_gate)
            {
                if (_disposed || _active is not null) return;
                _active = candidate;
                candidate = null;
                _cluster = cluster;
                foreach (var metadata in manifests.SelectMany(m => m!.Snapshots))
                {
                    var index = DatasetContracts.IndexOf(metadata.DatasetId);if(index<0)continue;
                    _highWater[index] = Math.Max(_highWater[index], metadata.Generation);
                }
            }
        }
        finally { candidate?.Dispose(); }
    }
    private IEnumerable<SnapshotManifest> SchemaFallbacks(string? cluster){foreach(var version in DatasetContracts.All.SelectMany(d=>d.Decoders).Select(d=>d.SchemaVersion).Distinct()){var manifest=ReadCompatibleManifest($"fallback-schema-{version}.json",cluster);if(manifest is not null)yield return manifest;}}
}
