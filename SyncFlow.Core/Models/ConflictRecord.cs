using System;

namespace SyncFlow.Core.Models;

public sealed record ConflictRecord
{
    public Guid Id { get; init; } = Guid.NewGuid();

    // Entity that has conflict
    public Guid EntityId { get; init; }
    public string TypeName { get; init; } = string.Empty;

    // Local and incoming snapshots (can be null if missing)
    public SyncEntity? Local { get; init; }
    public SyncEntity? Incoming { get; init; }

    public DateTime CreatedAt { get; init; } = DateTime.UtcNow;
    public DateTime? UpdatedAt { get; init; }

    // Resolution metadata
    public bool IsResolved { get; init; }
    public DateTime? ResolvedAt { get; init; }
    public string? ResolvedBy { get; init; }
    public string? ResolutionNote { get; init; }
}