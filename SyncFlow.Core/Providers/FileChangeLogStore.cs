using System.Collections.Concurrent;
using System.Text.Json;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.Providers;

public class FileChangeLogStore : IChangeLogStore
{
    private readonly string _filePath;
    private List<ChangeBatch> _batches = new();

    // key: remoteAgentId
    private readonly ConcurrentDictionary<string, SyncCursor> _cursors = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<Guid, bool> _appliedBatchIds = new();

    public FileChangeLogStore(string filePath)
    {
        _filePath = filePath;

        if (File.Exists(_filePath))
        {
            var json = File.ReadAllText(_filePath);
            if (!string.IsNullOrWhiteSpace(json))
            {
                _batches = JsonSerializer.Deserialize<List<ChangeBatch>>(json) ?? new List<ChangeBatch>();
                foreach (var b in _batches)
                    _appliedBatchIds.TryAdd(b.Id, true);
            }
        }
    }

    public async Task SaveBatchAsync(ChangeBatch batch, CancellationToken ct = default)
    {
        _batches.Add(batch);
        _appliedBatchIds.TryAdd(batch.Id, true);
        await SaveToFileAsync(ct);
    }

    public Task<IEnumerable<ChangeBatch>> GetChangesSinceAsync(string remoteAgentId, DateTime since, CancellationToken ct = default)
    {
        var changes = _batches
            .Where(b => b.Timestamp > since)
            .OrderBy(b => b.Timestamp)
            .AsEnumerable();

        return Task.FromResult(changes);
    }

    public Task<SyncCursor> GetCursorAsync(string remoteAgentId, CancellationToken ct = default)
    {
        if (_cursors.TryGetValue(remoteAgentId, out var cursor))
            return Task.FromResult(cursor);

        var empty = Activator.CreateInstance<SyncCursor>()!;
        return Task.FromResult(empty);
    }

    public Task SetCursorAsync(string remoteAgentId, SyncCursor cursor, CancellationToken ct = default)
    {
        _cursors[remoteAgentId] = cursor;
        return Task.CompletedTask;
    }

    public Task<bool> HasAppliedAsync(Guid batchId, CancellationToken ct = default)
        => Task.FromResult(_appliedBatchIds.ContainsKey(batchId));

    public Task MarkDeliveredAsync(Guid batchId, CancellationToken ct = default)
        => Task.CompletedTask;

    private async Task SaveToFileAsync(CancellationToken ct)
    {
        var json = JsonSerializer.Serialize(_batches, new JsonSerializerOptions { WriteIndented = true });
        await File.WriteAllTextAsync(_filePath, json, ct);
    }
}