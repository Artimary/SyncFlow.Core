namespace SyncFlow.Core.Models;

public sealed record ChangeBatchWire
{
    public Guid Id { get; init; } = Guid.NewGuid();
    public DateTime Timestamp { get; init; } = DateTime.UtcNow;
    public List<SyncEntityWire> Changes { get; init; } = new();
}