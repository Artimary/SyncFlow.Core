using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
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

    public FileChangeLogStore(string filePath)
    {
        _filePath = filePath;
        _cursorsFilePath = filePath + ".cursors.json";
        _deliveredFilePath = filePath + ".delivered.json";

        EnsureStorageDirectory();
        LoadBatches();
        LoadCursors();
        LoadDelivered();
    }

    public async Task SaveBatchAsync(ChangeBatch batch, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(batch);

        await _gate.WaitAsync(ct);
        try
        {
            // Prevent duplicate append of the same batch id
            if (_appliedBatchIds.ContainsKey(batch.Id))
                return;

            await AppendBatchAsync(batch, ct);
            _batches.Add(batch);
            _appliedBatchIds[batch.Id] = true;
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task<IEnumerable<ChangeBatch>> GetChangesSinceAsync(string remoteAgentId, DateTime since, CancellationToken ct = default)
    {
        var peerKey = NormalizeKey(remoteAgentId);

        await _gate.WaitAsync(ct);
        try
        {
            _deliveredByPeer.TryGetValue(peerKey, out var deliveredSet);

            return _batches
                .Where(b => b.Timestamp >= since && !(deliveredSet?.ContainsKey(b.Id) ?? false))
                .OrderBy(b => b.Timestamp)
                .ThenBy(b => b.Id)
                .ToList();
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
            // Durable immediately: no delayed queue, no loss on crash before flush
            _appliedBatchIds[batchId] = true;

            var deliveredForPeer = _deliveredByPeer.GetOrAdd(peerKey, _ => new ConcurrentDictionary<Guid, bool>());
            deliveredForPeer[batchId] = true;

            await SaveDeliveredToFileAsync(ct);
        }
        finally
        {
            _gate.Release();
        }
    }

    private void LoadBatches()
    {
        if (!File.Exists(_filePath))
            return;

        var firstNonEmptyLine = File.ReadLines(_filePath)
            .FirstOrDefault(line => !string.IsNullOrWhiteSpace(line));

        if (string.IsNullOrWhiteSpace(firstNonEmptyLine))
            return;

        if (firstNonEmptyLine.TrimStart().StartsWith("[", StringComparison.Ordinal))
        {
            var legacyContent = File.ReadAllText(_filePath);
            if (string.IsNullOrWhiteSpace(legacyContent))
                return;

            var legacyBatches = JsonSerializer.Deserialize<List<ChangeBatch>>(legacyContent) ?? new List<ChangeBatch>();

            foreach (var batch in legacyBatches)
            {
                _batches.Add(batch);
                _appliedBatchIds[batch.Id] = true;
            }

            if (legacyBatches.Count == 0)
            {
                File.WriteAllText(_filePath, string.Empty);
            }
            else
            {
                RewriteAsNdjson(legacyBatches);
            }

            return;
        }

        foreach (var line in File.ReadLines(_filePath))
        {
            if (string.IsNullOrWhiteSpace(line))
                continue;

            var batch = JsonSerializer.Deserialize<ChangeBatch>(line);
            if (batch is null)
                continue;

            _batches.Add(batch);
            _appliedBatchIds[batch.Id] = true;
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

        foreach (var (key, cursor) in cursors)
            _cursors[key] = cursor;
    }

    private void LoadDelivered()
    {
        if (!File.Exists(_deliveredFilePath))
            return;

        var json = File.ReadAllText(_deliveredFilePath);
        if (string.IsNullOrWhiteSpace(json))
            return;

        var delivered = JsonSerializer.Deserialize<Dictionary<string, List<Guid>>>(json);
        if (delivered is null)
            return;

        foreach (var (peerKey, batchIds) in delivered)
        {
            var set = _deliveredByPeer.GetOrAdd(peerKey, _ => new ConcurrentDictionary<Guid, bool>());

            foreach (var batchId in batchIds)
            {
                set[batchId] = true;
                _appliedBatchIds[batchId] = true;
            }
        }
    }

    private async Task AppendBatchAsync(ChangeBatch batch, CancellationToken ct)
    {
        var line = JsonSerializer.Serialize(batch);
        await File.AppendAllTextAsync(_filePath, line + Environment.NewLine, ct);
    }

    private void RewriteAsNdjson(IEnumerable<ChangeBatch> batches)
    {
        var lines = batches.Select(b => JsonSerializer.Serialize(b));
        File.WriteAllLines(_filePath, lines);
    }

    private async Task SaveCursorsToFileAsync(CancellationToken ct)
    {
        var json = JsonSerializer.Serialize(_cursors.ToDictionary(k => k.Key, v => v.Value));
        await File.WriteAllTextAsync(_cursorsFilePath, json, ct);
    }

    private async Task SaveDeliveredToFileAsync(CancellationToken ct)
    {
        var snapshot = _deliveredByPeer.ToDictionary(
            kv => kv.Key,
            kv => kv.Value.Where(x => x.Value).Select(x => x.Key).ToList());

        var json = JsonSerializer.Serialize(snapshot);
        await File.WriteAllTextAsync(_deliveredFilePath, json, ct);
    }

    private void EnsureStorageDirectory()
    {
        var directory = Path.GetDirectoryName(Path.GetFullPath(_filePath));
        if (!string.IsNullOrWhiteSpace(directory))
            Directory.CreateDirectory(directory);
    }

    private static string NormalizeKey(string remoteAgentId)
        => string.IsNullOrWhiteSpace(remoteAgentId) ? string.Empty : remoteAgentId.Trim();

    public async ValueTask DisposeAsync()
    {
        await _gate.WaitAsync(CancellationToken.None);
        try
        {
            await SaveDeliveredToFileAsync(CancellationToken.None);
            await SaveCursorsToFileAsync(CancellationToken.None);
        }
        finally
        {
            _gate.Release();
        }

        _gate.Dispose();
    }
}