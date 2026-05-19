using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Serialization;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.Providers;

/// <summary>
/// File-based change log store with on-disk batch storage and in-memory index.
/// Each batch is stored as a separate file; only metadata (cursors, delivered flags) kept in RAM.
/// </summary>
public sealed class FileChangeLogStore : IChangeLogStore, IAsyncDisposable
{
    private readonly string _batchesDir;
    private readonly string _cursorsFilePath;
    private readonly string _deliveredFilePath;
    private readonly string _indexFilePath;
    private readonly SemaphoreSlim _gate = new(1, 1);

    // In-memory index: small, contains only metadata (no payload)
    private List<BatchInfo> _batchIndex = new();
    private readonly ConcurrentDictionary<string, SyncCursor> _cursors = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<Guid, bool>> _deliveredByPeer = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<Guid, bool> _appliedBatchIds = new();

    private readonly BlockingCollection<ChangeBatch> _writeQueue = new();
    private readonly CancellationTokenSource _writerCts = new();
    private readonly Task _writerTask;
    private readonly TimeSpan _writerFlushInterval = TimeSpan.FromMilliseconds(500);
    private readonly int _writerMaxBatch = 64; // fewer items since each is a separate file

    public FileChangeLogStore(string changeLogPath)
    {
        var dir = Path.GetDirectoryName(changeLogPath) ?? ".";
        _batchesDir = Path.Combine(dir, "batches");
        _cursorsFilePath = Path.Combine(dir, "batches.cursors.json");
        _deliveredFilePath = Path.Combine(dir, "batches.delivered.json");
        _indexFilePath = Path.Combine(dir, "batches.index.json");

        EnsureStorageDirectory();
        LoadIndex();
        LoadCursors();
        LoadDelivered();

        _writerTask = Task.Run(() => WriterLoopAsync(_writerCts.Token));
    }

    public async Task SaveBatchAsync(ChangeBatch batch, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(batch);

        if (await HasAppliedAsync(batch.Id, ct))
            return; // Already saved, skip duplicate

        // Queue for background writer
        _writeQueue.Add(batch, ct);
    }

    public async Task<IEnumerable<ChangeBatch>> GetChangesSinceAsync(string remoteAgentId, DateTime since, CancellationToken ct = default)
        => await GetChangesSinceAsync(remoteAgentId, since, int.MaxValue, ct);

    public async Task<IEnumerable<ChangeBatch>> GetChangesSinceAsync(string remoteAgentId, DateTime since, int maxChanges, CancellationToken ct = default)
    {
        var peerKey = NormalizeKey(remoteAgentId);

        await _gate.WaitAsync(ct);
        try
        {
            var delivered = _deliveredByPeer.TryGetValue(peerKey, out var d)
                ? d
                : new ConcurrentDictionary<Guid, bool>();

            // Find batch infos matching criteria
            var batchesToSend = _batchIndex
                .Where(b => b.Timestamp > since && !delivered.ContainsKey(b.Id))
                .OrderBy(b => b.Timestamp)
                .ToList();

            if (batchesToSend.Count == 0)
                return Enumerable.Empty<ChangeBatch>();

            var result = new List<ChangeBatch>();
            var changeCount = 0;

            foreach (var info in batchesToSend)
            {
                ct.ThrowIfCancellationRequested();

                // Load batch from disk (on-demand)
                var batch = await LoadBatchFromDiskAsync(info, ct); // ← добавить await
                if (batch == null)
                    continue;

                result.Add(batch);
                changeCount += batch.Changes.Count;

                if (changeCount >= maxChanges)
                    break;
            }

            return result;
        }
        finally
        {
            _gate.Release();
        }
    }

    public Task<SyncCursor?> GetCursorAsync(string remoteAgentId, CancellationToken ct = default)
    {
        var peerKey = NormalizeKey(remoteAgentId);
        return Task.FromResult(_cursors.TryGetValue(peerKey, out var cursor) ? cursor : null);
    }

    public async Task SetCursorAsync(string remoteAgentId, SyncCursor cursor, CancellationToken ct = default)
    {
        var peerKey = NormalizeKey(remoteAgentId);

        await _gate.WaitAsync(ct);
        try
        {
            _cursors[peerKey] = cursor;
            await SaveCursorsToFileAsync(ct);
        }
        finally
        {
            _gate.Release();
        }
    }

    public Task<bool> HasAppliedAsync(Guid batchId, CancellationToken ct = default)
        => Task.FromResult(_appliedBatchIds.ContainsKey(batchId));

    public async Task MarkDeliveredAsync(string remoteAgentId, Guid batchId, CancellationToken ct = default)
    {
        var peerKey = NormalizeKey(remoteAgentId);

        await _gate.WaitAsync(ct);
        try
        {
            var peerDelivered = _deliveredByPeer.GetOrAdd(peerKey, _ => new ConcurrentDictionary<Guid, bool>());
            peerDelivered[batchId] = true;
            await SaveDeliveredToFileAsync(ct);
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task<SyncEntity?> GetLastDeletedStateAsync(Guid entityId, CancellationToken ct = default)
    {
        await _gate.WaitAsync(ct);
        try
        {
            // Ищем самый поздний батч и внутри него — последнюю удалённую версию сущности
            foreach (var info in _batchIndex
                         .OrderByDescending(b => b.Timestamp)
                         .ThenByDescending(b => b.Id))
            {
                ct.ThrowIfCancellationRequested();

                var batch = await LoadBatchFromDiskAsync(info, ct);
                if (batch is null || batch.Changes.Count == 0)
                    continue;

                var deletedState = batch.Changes
                    .Where(x => x.Id == entityId && x.IsDeleted)
                    .OrderByDescending(x => x.UpdatedAt)
                    .ThenByDescending(x => x.Version)
                    .FirstOrDefault();

                if (deletedState is not null)
                    return deletedState;
            }

            return null;
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task<SyncEntity?> RebuildEntityStateAsync(Guid entityId, DateTime asOfUtc, CancellationToken ct = default)
    {
        await _gate.WaitAsync(ct);
        try
        {
            // Собираем все изменения сущности до указанного момента времени
            var relevantChanges = new List<SyncEntity>();

            foreach (var info in _batchIndex
                         .Where(b => b.Timestamp <= asOfUtc)
                         .OrderBy(b => b.Timestamp)
                         .ThenBy(b => b.Id))
            {
                ct.ThrowIfCancellationRequested();

                var batch = await LoadBatchFromDiskAsync(info, ct);
                if (batch is null || batch.Changes.Count == 0)
                    continue;

                // Фильтруем изменения для нужной сущности
                var entityChanges = batch.Changes
                    .Where(x => x.Id == entityId && x.UpdatedAt <= asOfUtc)
                    .OrderBy(x => x.UpdatedAt)
                    .ThenBy(x => x.Version)
                    .ToList();

                relevantChanges.AddRange(entityChanges);
            }

            if (relevantChanges.Count == 0)
                return null;

            // Берём последнее состояние (самое свежее)
            var finalState = relevantChanges[^1];

            return finalState;
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task<int> CleanupOlderThanAsync(DateTime olderThan, CancellationToken ct = default)
    {
        await _gate.WaitAsync(ct);
        try
        {
            var toDelete = _batchIndex.Where(b => b.Timestamp < olderThan).ToList();
            int deleted = 0;

            foreach (var info in toDelete)
            {
                var filePath = Path.Combine(_batchesDir, info.FileName);
                try
                {
                    if (File.Exists(filePath))
                    {
                        File.Delete(filePath);
                        deleted++;
                    }
                }
                catch { /* ignore */ }
            }

            _batchIndex.RemoveAll(b => b.Timestamp < olderThan);
            await SaveIndexAsync(ct);

            return deleted;
        }
        finally
        {
            _gate.Release();
        }
    }

    // ===== Private =====

    private void EnsureStorageDirectory()
    {
        Directory.CreateDirectory(_batchesDir);
    }

    private void LoadIndex()
    {
        if (!File.Exists(_indexFilePath))
            return;

        try
        {
            var json = File.ReadAllText(_indexFilePath);
            _batchIndex = JsonSerializer.Deserialize<List<BatchInfo>>(json) ?? new();

            // Rebuild applied IDs from index
            foreach (var info in _batchIndex)
                _appliedBatchIds[info.Id] = true;
        }
        catch { /* corrupted index, start fresh */ }
    }

    private async Task SaveIndexAsync(CancellationToken ct)
    {
        var json = JsonSerializer.Serialize(_batchIndex);
        await File.WriteAllTextAsync(_indexFilePath, json, ct);
    }

    private void LoadCursors()
    {
        if (!File.Exists(_cursorsFilePath))
            return;

        try
        {
            var json = File.ReadAllText(_cursorsFilePath);
            var cursors = JsonSerializer.Deserialize<Dictionary<string, SyncCursor>>(json);
            if (cursors is not null)
                foreach (var kv in cursors)
                    _cursors[kv.Key] = kv.Value;
        }
        catch { /* ignore */ }
    }

    private async Task SaveCursorsToFileAsync(CancellationToken ct)
    {
        var json = JsonSerializer.Serialize(_cursors.ToDictionary(x => x.Key, x => x.Value));
        await File.WriteAllTextAsync(_cursorsFilePath, json, ct);
    }

    private void LoadDelivered()
    {
        if (!File.Exists(_deliveredFilePath))
            return;

        try
        {
            var json = File.ReadAllText(_deliveredFilePath);
            var delivered = JsonSerializer.Deserialize<Dictionary<string, Dictionary<Guid, bool>>>(json);
            if (delivered is not null)
                foreach (var peerKv in delivered)
                {
                    var peerDict = new ConcurrentDictionary<Guid, bool>();
                    foreach (var batchKv in peerKv.Value)
                        peerDict[batchKv.Key] = batchKv.Value;
                    _deliveredByPeer[peerKv.Key] = peerDict;
                }
        }
        catch { /* ignore */ }
    }

    private async Task SaveDeliveredToFileAsync(CancellationToken ct)
    {
        var dict = _deliveredByPeer.ToDictionary(
            x => x.Key,
            x => x.Value.ToDictionary(kv => kv.Key, kv => kv.Value));
        var json = JsonSerializer.Serialize(dict);
        await File.WriteAllTextAsync(_deliveredFilePath, json, ct);
    }

    private async Task<ChangeBatch?> LoadBatchFromDiskAsync(BatchInfo info, CancellationToken ct)
    {
        var filePath = Path.Combine(_batchesDir, info.FileName);
        if (!File.Exists(filePath))
            return null;

        try
        {
            var json = await File.ReadAllTextAsync(filePath, ct);
            var wire = JsonSerializer.Deserialize<ChangeBatchWire>(json);
            return wire is not null ? ToInternal(wire) : null;
        }
        catch { return null; }
    }

    private async Task WriterLoopAsync(CancellationToken ct)
    {
        var buffer = new List<ChangeBatch>(_writerMaxBatch);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                try
                {
                    ChangeBatch first;
                    try
                    {
                        first = _writeQueue.Take(ct);
                    }
                    catch (OperationCanceledException) { break; }

                    buffer.Add(first);

                    while (buffer.Count < _writerMaxBatch && _writeQueue.TryTake(out var next))
                        buffer.Add(next);

                    var sw = Stopwatch.StartNew();
                    while (sw.Elapsed < _writerFlushInterval && buffer.Count < _writerMaxBatch)
                    {
                        if (_writeQueue.TryTake(out var extra))
                            buffer.Add(extra);
                        else
                            await Task.Delay(50, ct);
                    }

                    await WriteBatchesAsync(buffer, ct);
                    buffer.Clear();
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    break;
                }
                catch
                {
                    await Task.Delay(200, ct);
                }
            }
        }
        finally
        {
            var remaining = new List<ChangeBatch>();
            while (_writeQueue.TryTake(out var b))
                remaining.Add(b);
            if (buffer.Count > 0)
                remaining.InsertRange(0, buffer);
            if (remaining.Count > 0)
            {
                try { await WriteBatchesAsync(remaining, CancellationToken.None); } catch { }
            }
        }
    }

    private async Task WriteBatchesAsync(IReadOnlyCollection<ChangeBatch> batches, CancellationToken ct)
    {
        if (batches.Count == 0) return;

        var newIndexEntries = new List<BatchInfo>();

        foreach (var batch in batches)
        {
            var fileName = $"{batch.Id:N}.json";
            var filePath = Path.Combine(_batchesDir, fileName);
            var wire = ToWire(batch);
            var json = JsonSerializer.Serialize(wire);

            await File.WriteAllTextAsync(filePath, json, ct);

            newIndexEntries.Add(new BatchInfo
            {
                Id = batch.Id,
                Timestamp = batch.Timestamp,
                FileName = fileName,
                ChangesCount = batch.Changes.Count
            });

            _appliedBatchIds[batch.Id] = true;
        }

        // Update in-memory index
        await _gate.WaitAsync(ct);
        try
        {
            _batchIndex.AddRange(newIndexEntries);
            await SaveIndexAsync(ct);
        }
        finally
        {
            _gate.Release();
        }
    }

    private static ChangeBatchWire ToWire(ChangeBatch batch) => new()
    {
        Id = batch.Id,
        Timestamp = batch.Timestamp,
        Changes = batch.Changes.Select(e => new SyncEntityWire
        {
            Id = e.Id,
            TypeName = e.TypeName,
            SchemaVersion = e.SchemaVersion,
            Payload = System.Text.Encoding.UTF8.GetString(e.PayloadUtf8),
            UpdatedAt = e.UpdatedAt,
            IsDeleted = e.IsDeleted
        }).ToList()
    };

    private static ChangeBatch ToInternal(ChangeBatchWire batch) => new()
    {
        Id = batch.Id,
        Timestamp = batch.Timestamp,
        Changes = batch.Changes.Select(e => new SyncEntity
        {
            Id = e.Id,
            TypeName = e.TypeName,
            SchemaVersion = e.SchemaVersion,
            PayloadUtf8 = System.Text.Encoding.UTF8.GetBytes(e.Payload ?? "{}"),
            UpdatedAt = e.UpdatedAt,
            IsDeleted = e.IsDeleted
        }).ToList()
    };

    private static string NormalizeKey(string remoteAgentId)
        => string.IsNullOrWhiteSpace(remoteAgentId) ? string.Empty : remoteAgentId.Trim();

    public async ValueTask DisposeAsync()
    {
        _writerCts.Cancel();
        try { await _writerTask.ConfigureAwait(false); } catch { }

        _gate.Dispose();
        _writeQueue.Dispose();
        _writerCts.Dispose();
    }
}

/// <summary>
/// Lightweight batch metadata (no payload).
/// </summary>
[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
public sealed class BatchInfo
{
    public Guid Id { get; set; }
    public DateTime Timestamp { get; set; }
    public string FileName { get; set; } = string.Empty;
    public int ChangesCount { get; set; }
}