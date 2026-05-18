namespace SyncFlow.Core.Models;

public sealed record SyncEntityWire
{
    public Guid Id { get; init; }
    public string TypeName { get; init; } = string.Empty;
    public int SchemaVersion { get; init; } = 1;
    public string Payload { get; init; } = "{}";
    public DateTime UpdatedAt { get; init; }
    public bool IsDeleted { get; init; }
    public long Version { get; init; } = 0;
}