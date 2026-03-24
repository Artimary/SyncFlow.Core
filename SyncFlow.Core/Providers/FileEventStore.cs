using System.Text.Json;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.Providers;

public sealed class FileEventStore : IEventStore
{
    private readonly string _filePath;
    private readonly SemaphoreSlim _gate = new(1, 1);

    public FileEventStore(string filePath) => _filePath = filePath;

    public async Task AppendAsync(SyncEvent @event, CancellationToken ct = default)
    {
        await _gate.WaitAsync(ct);
        try
        {
            Directory.CreateDirectory(Path.GetDirectoryName(_filePath)!);
            await File.AppendAllTextAsync(_filePath, JsonSerializer.Serialize(@event) + Environment.NewLine, ct);
        }
        finally { _gate.Release(); }
    }

    public async Task<IReadOnlyList<SyncEvent>> ReadEntityStreamAsync(Guid entityId, CancellationToken ct = default)
        => (await ReadAllAsync(ct)).Where(e => e.EntityId == entityId).OrderBy(e => e.OccurredAtUtc).ToList();

    public async Task<IReadOnlyList<SyncEvent>> ReadSinceAsync(string remoteAgentId, DateTime sinceUtc, CancellationToken ct = default)
        => (await ReadAllAsync(ct)).Where(e => e.OccurredAtUtc > sinceUtc).OrderBy(e => e.OccurredAtUtc).ToList();

    public async Task<bool> ContainsAsync(Guid eventId, CancellationToken ct = default)
        => (await ReadAllAsync(ct)).Any(e => e.EventId == eventId);

    private async Task<List<SyncEvent>> ReadAllAsync(CancellationToken ct)
    {
        if (!File.Exists(_filePath)) return [];
        var lines = await File.ReadAllLinesAsync(_filePath, ct);
        return lines
            .Where(l => !string.IsNullOrWhiteSpace(l))
            .Select(l => JsonSerializer.Deserialize<SyncEvent>(l)!)
            .ToList();
    }
}