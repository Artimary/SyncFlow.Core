// ...existing code...
using System.Text.Json;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.Providers;

public sealed class FilePendingConflictStore : IPendingConflictStore, IAsyncDisposable
{
    private readonly string _filePath;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly Dictionary<Guid, ConflictRecord> _store = new();
    private readonly JsonSerializerOptions _jsonOptions = new(JsonSerializerDefaults.Web) { WriteIndented = true };

    public FilePendingConflictStore(string filePath)
    {
        _filePath = filePath ?? throw new ArgumentNullException(nameof(filePath));
        Directory.CreateDirectory(Path.GetDirectoryName(_filePath) ?? ".");
        LoadFromFile();
    }
    
    private void LoadFromFile()
    {
        try
        {
            if (!File.Exists(_filePath)) return;
            var txt = File.ReadAllText(_filePath);
            if (string.IsNullOrWhiteSpace(txt)) return;

            var list = JsonSerializer.Deserialize<List<ConflictRecord>>(txt, _jsonOptions);
            if (list == null) return;

            foreach (var r in list)
                _store[r.Id] = r;
        }
        catch
        {
            // best-effort load; ignore and start empty
        }
    }

    private async Task PersistAsync(CancellationToken ct = default)
    {
        var tmp = _filePath + ".tmp";
        var list = _store.Values.ToList();
        var txt = JsonSerializer.Serialize(list, _jsonOptions);
        await File.WriteAllTextAsync(tmp, txt, ct).ConfigureAwait(false);
        File.Replace(tmp, _filePath, null);
    }

    public async Task AddAsync(ConflictRecord record, CancellationToken ct = default)
    {
        if (record == null) throw new ArgumentNullException(nameof(record));
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (_store.ContainsKey(record.Id))
                throw new InvalidOperationException($"ConflictRecord with Id {record.Id} already exists.");

            _store[record.Id] = record;
            await PersistAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task UpdateAsync(ConflictRecord record, CancellationToken ct = default)
    {
        if (record == null) throw new ArgumentNullException(nameof(record));
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (!_store.ContainsKey(record.Id))
                throw new KeyNotFoundException($"ConflictRecord with Id {record.Id} not found.");

            _store[record.Id] = record;
            await PersistAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _gate.Release();
        }
    }

    public Task<ConflictRecord?> GetByIdAsync(Guid id, CancellationToken ct = default)
    {
        _store.TryGetValue(id, out var rec);
        return Task.FromResult(rec);
    }

    public Task<IEnumerable<ConflictRecord>> GetAllAsync(CancellationToken ct = default)
    {
        var list = _store.Values.OrderBy(r => r.CreatedAt).ToList().AsEnumerable();
        return Task.FromResult(list);
    }

    public async Task RemoveAsync(Guid id, CancellationToken ct = default)
    {
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (_store.Remove(id))
                await PersistAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _gate.Release();
        }
    }

    public Task<int> CountAsync(CancellationToken ct = default)
        => Task.FromResult(_store.Count);

    public ValueTask DisposeAsync()
    {
        _gate.Dispose();
        return ValueTask.CompletedTask;
    }
}
// ...existing code...