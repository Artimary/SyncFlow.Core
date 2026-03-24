using System.Collections.Concurrent;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.ChangeTracking;

public enum ConflictState
{
    Detected = 1,
    Resolved = 2
}

public sealed class IncomingLogEntry
{
    public Guid EntityId { get; init; }
    public string TypeName { get; init; } = string.Empty;
    public SyncEntity Incoming { get; init; } = default!;
    public SyncEntity? LocalHeadAtDetection { get; init; }
    public DateTime ReceivedAtUtc { get; init; } = DateTime.UtcNow;
    public ConflictState State { get; set; } = ConflictState.Detected;
    public string? Note { get; set; }
}

public sealed class IncomingLog
{
    private readonly ConcurrentDictionary<(string TypeName, Guid Id), IncomingLogEntry> _entries = new();

    public void AddDetected(SyncEntity incoming, SyncEntity? localHead, string? note = null)
    {
        _entries[(incoming.TypeName, incoming.Id)] = new IncomingLogEntry
        {
            EntityId = incoming.Id,
            TypeName = incoming.TypeName,
            Incoming = incoming,
            LocalHeadAtDetection = localHead,
            State = ConflictState.Detected,
            Note = note
        };
    }

    public void MarkResolved(string typeName, Guid id, string? note = null)
    {
        if (_entries.TryGetValue((typeName, id), out var e))
        {
            e.State = ConflictState.Resolved;
            e.Note = note;
        }
    }

    public IReadOnlyList<IncomingLogEntry> GetDetected()
        => _entries.Values.Where(x => x.State == ConflictState.Detected).ToList();

    public bool TryGet(string typeName, Guid id, out IncomingLogEntry? entry)
        => _entries.TryGetValue((typeName, id), out entry);
}