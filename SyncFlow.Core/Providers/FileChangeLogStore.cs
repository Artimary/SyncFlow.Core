using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Nodes;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.Providers;

public sealed class FileChangeLogStore : IChangeLogStore, IAsyncDisposable
{
    private readonly string _filePath;
    private readonly string _cursorsFilePath;
    private readonly string _deliveredFilePath;
    private readonly SemaphoreSlim _gate = new(1, 1);

    private readonly List<ChangeBatch> _batches = new();
    private readonly ConcurrentDictionary<string, SyncCursor> _cursors = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<Guid, bool> _appliedBatchIds = new();
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<Guid, bool>> _deliveredByPeer = new(StringComparer.Ordinal);

    private readonly BlockingCollection<ChangeBatch> _writeQueue = new();
    private readonly CancellationTokenSource _writerCts = new();
    private readonly Task _writerTask;
    private readonly TimeSpan _writerFlushInterval = TimeSpan.FromMilliseconds(500); // ← Reduced from 2s
    private readonly int _writerMaxBatch = 1024;


    public FileChangeLogStore(string filePath)
    {
        _filePath = filePath;
        _cursorsFilePath = filePath + ".cursors.json";
        _deliveredFilePath = filePath + ".delivered.json";

        EnsureStorageDirectory();
        LoadBatches();
        LoadCursors();
        LoadDelivered();

        _writerTask = Task.Run(() => WriterLoopAsync(_writerCts.Token));
    }

    public async Task SaveBatchAsync(ChangeBatch batch, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(batch);
        var swGate = Stopwatch.StartNew();
        await _gate.WaitAsync(ct);
        swGate.Stop();
        Console.WriteLine($"[TIMING] FileChangeLogStore: gate wait took {swGate.ElapsedMilliseconds} ms");

        try
        {
            if (_appliedBatchIds.ContainsKey(batch.Id))
                return;

            var swAdd = Stopwatch.StartNew();
            _batches.Add(batch);
            _appliedBatchIds[batch.Id] = true;
            swAdd.Stop();
            Console.WriteLine($"[TIMING] FileChangeLogStore: in-memory add took {swAdd.ElapsedMilliseconds} ms");

            var swQueue = Stopwatch.StartNew();
            _writeQueue.Add(batch, ct);
            swQueue.Stop();
            Console.WriteLine($"[TIMING] FileChangeLogStore: enqueue took {swQueue.ElapsedMilliseconds} ms");
        }
        finally { _gate.Release(); }
    }

    public async Task<IEnumerable<ChangeBatch>> GetChangesSinceAsync(string remoteAgentId, DateTime since, CancellationToken ct = default)
{
    var peerKey = NormalizeKey(remoteAgentId);

    await _gate.WaitAsync(ct);
    try
    {
        var peerDelivered = _deliveredByPeer.TryGetValue(peerKey, out var delivered)
            ? delivered
            : new ConcurrentDictionary<Guid, bool>();

        return _batches
            .Where(b => b.Timestamp > since && !peerDelivered.ContainsKey(b.Id))
            .OrderBy(b => b.Timestamp)
            .ToList();
    }
    finally { _gate.Release(); }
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
        finally { _gate.Release(); }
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
        finally { _gate.Release(); }
    }

    private void LoadBatches()
    {
        if (!File.Exists(_filePath))
            return;

        var lines = File.ReadAllLines(_filePath);
        foreach (var line in lines)
        {
            if (string.IsNullOrWhiteSpace(line))
                continue;

            try
            {
                // ✅ Сначала пытаемся новый формат (ChangeBatchWire)
                var wire = JsonSerializer.Deserialize<ChangeBatchWire>(line);
                if (wire != null)
                {
                    var batch = ToInternal(wire);
                    _batches.Add(batch);
                    _appliedBatchIds[batch.Id] = true;
                    continue;
                }
            }
            catch (JsonException)
            {
                // Если новый формат не подошёл, пытаемся старый
            }

            try
            {
                // ✅ Пытаемся старый формат (для совместимости)
                var oldBatch = JsonSerializer.Deserialize<OldChangeBatchFormat>(line);
                if (oldBatch != null)
                {
                    var batch = MigrateFromOldFormat(oldBatch);
                    _batches.Add(batch);
                    _appliedBatchIds[batch.Id] = true;
                }
            }
            catch (JsonException ex)
            {
                // Логируем, но не падаем
                System.Diagnostics.Debug.WriteLine($"Failed to deserialize batch line: {ex.Message}");
            }
        }
    }

    private void LoadCursors()
    {
        if (!File.Exists(_cursorsFilePath))
            return;

        var json = File.ReadAllText(_cursorsFilePath);

        if (string.IsNullOrWhiteSpace(json))
            return;

        var cursors = JsonSerializer.Deserialize<Dictionary<string, SyncCursor>>(json);

        if (cursors is null)
            return;

        foreach (var kv in cursors)
            _cursors[kv.Key] = kv.Value;
    }

    private void LoadDelivered()
    {
        if (!File.Exists(_deliveredFilePath))
            return;

        var json = File.ReadAllText(_deliveredFilePath);

        if (string.IsNullOrWhiteSpace(json))
            return;

        var delivered = JsonSerializer.Deserialize<Dictionary<string, Dictionary<Guid, bool>>>(json);

        if (delivered is null)
            return;

        foreach (var peerKv in delivered)
        {
            var peerDict = new ConcurrentDictionary<Guid, bool>();
            foreach (var batchKv in peerKv.Value)
                peerDict[batchKv.Key] = batchKv.Value;

            _deliveredByPeer[peerKv.Key] = peerDict;
        }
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
                    // block until first item or cancellation
                    ChangeBatch first;
                    try
                    {
                        first = _writeQueue.Take(ct);
                    }
                    catch (OperationCanceledException) { break; }

                    buffer.Add(first);

                    // drain up to max quickly
                    while (buffer.Count < _writerMaxBatch && _writeQueue.TryTake(out var next))
                        buffer.Add(next);

                    // also wait a short interval to coalesce more items
                    var sw = System.Diagnostics.Stopwatch.StartNew();
                    while (sw.Elapsed < _writerFlushInterval && buffer.Count < _writerMaxBatch)
                    {
                        if (_writeQueue.TryTake(out var extra))
                            buffer.Add(extra);
                        else
                            await Task.Delay(50, ct);
                    }

                    await AppendBatchesAsync(buffer, ct);
                    buffer.Clear();
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    break;
                }
                catch
                {
                    // swallow to keep writer alive; small delay to avoid tight loop
                    await Task.Delay(200, ct);
                }
            }
        }
        finally
        {
            // flush remaining
            var remaining = new List<ChangeBatch>();
            while (_writeQueue.TryTake(out var b))
                remaining.Add(b);

            if (buffer.Count > 0) remaining.InsertRange(0, buffer);
            if (remaining.Count > 0)
            {
                try { await AppendBatchesAsync(remaining, CancellationToken.None); } catch { /* best-effort */ }
            }
        }
    }

    private async Task AppendBatchesAsync(IReadOnlyCollection<ChangeBatch> batches, CancellationToken ct)
    {
        if (batches == null || batches.Count == 0) return;

        var lines = batches
            .Select(b => JsonSerializer.Serialize(ToWire(b)));

        var payload = string.Join(Environment.NewLine, lines) + Environment.NewLine;
        await File.AppendAllTextAsync(_filePath, payload, ct);
    }

    private async Task AppendBatchAsync(ChangeBatch batch, CancellationToken ct)
    {
        var wire = ToWire(batch);
        var line = JsonSerializer.Serialize(wire);
        await File.AppendAllTextAsync(_filePath, line + Environment.NewLine, ct);
    }

    public async Task<IEnumerable<ChangeBatch>> GetChangesSinceAsync(string remoteAgentId, DateTime since, int maxChanges, CancellationToken ct = default)
    {
        var peerKey = NormalizeKey(remoteAgentId);

        await _gate.WaitAsync(ct);
        try
        {
            var peerDelivered = _deliveredByPeer.TryGetValue(peerKey, out var delivered)
                ? delivered
                : new ConcurrentDictionary<Guid, bool>();

            var result = new List<ChangeBatch>();
            var remaining = maxChanges;

            foreach (var batch in _batches.Where(b => b.Timestamp > since && !peerDelivered.ContainsKey(b.Id)).OrderBy(b => b.Timestamp))
            {
                result.Add(batch);
                remaining -= batch.Changes.Count;
                if (remaining <= 0)
                    break;
            }

            return result;
        }
        finally { _gate.Release(); }
    }

    private void RewriteAsNdjson(IEnumerable<ChangeBatch> batches)
    {
        var lines = batches
            .Select(b => JsonSerializer.Serialize(ToWire(b)))
            .ToList();

        File.WriteAllLines(_filePath, lines);
    }

    private async Task SaveCursorsToFileAsync(CancellationToken ct)
    {
        var json = JsonSerializer.Serialize(_cursors.ToDictionary(x => x.Key, x => x.Value));
        await File.WriteAllTextAsync(_cursorsFilePath, json, ct);
    }

    private async Task SaveDeliveredToFileAsync(CancellationToken ct)
    {
        var dict = _deliveredByPeer.ToDictionary(
            x => x.Key,
            x => (Dictionary<Guid, bool>)x.Value.ToDictionary(kv => kv.Key, kv => kv.Value));

        var json = JsonSerializer.Serialize(dict);
        await File.WriteAllTextAsync(_deliveredFilePath, json, ct);
    }

    private void EnsureStorageDirectory()
    {
        var directory = Path.GetDirectoryName(_filePath);
        if (!string.IsNullOrWhiteSpace(directory))
            Directory.CreateDirectory(directory);
    }

    private static string NormalizeKey(string remoteAgentId)
        => string.IsNullOrWhiteSpace(remoteAgentId) ? string.Empty : remoteAgentId.Trim();

    public async ValueTask DisposeAsync()
    {
        // stop writer
        _writerCts.Cancel();
        try { await _writerTask.ConfigureAwait(false); } catch { }

        await _gate.WaitAsync();
        try
        {
            RewriteAsNdjson(_batches);
        }
        finally
        {
            _gate.Dispose();
            _writeQueue.Dispose();
            _writerCts.Dispose();
        }
    }

    // ===== Wire format conversion =====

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

    // ===== Migration from old format =====

    /// <summary>
    /// Преобразует старый формат в новый.
    /// Старый формат имел Payload как string в OldSyncEntity.
    /// </summary>
    private static ChangeBatch MigrateFromOldFormat(OldChangeBatchFormat oldBatch)
    {
        var newChanges = oldBatch.Changes.Select(oldEntity => new SyncEntity
        {
            Id = oldEntity.Id,
            TypeName = oldEntity.TypeName,
            SchemaVersion = oldEntity.SchemaVersion,
            PayloadUtf8 = System.Text.Encoding.UTF8.GetBytes(oldEntity.Payload ?? "{}"),
            UpdatedAt = oldEntity.UpdatedAt,
            IsDeleted = oldEntity.IsDeleted
        }).ToList();

        return new ChangeBatch
        {
            Id = oldBatch.Id,
            Timestamp = oldBatch.Timestamp,
            Changes = newChanges
        };
    }

    // ===== Old format for migration =====

    /// <summary>
    /// Старый формат сущности для совместимости при загрузке.
    /// </summary>
    private sealed class OldSyncEntity
    {
        public Guid Id { get; set; }
        public string TypeName { get; set; } = string.Empty;
        public int SchemaVersion { get; set; } = 1;
        public string Payload { get; set; } = "{}"; // ← Было строкой
        public DateTime UpdatedAt { get; set; }
        public bool IsDeleted { get; set; }
    }

    /// <summary>
    /// Старый формат батча для совместимости при загрузке.
    /// </summary>
    private sealed class OldChangeBatchFormat
    {
        public Guid Id { get; set; } = Guid.NewGuid();
        public DateTime Timestamp { get; set; } = DateTime.UtcNow;
        public List<OldSyncEntity> Changes { get; set; } = new();
    }
}