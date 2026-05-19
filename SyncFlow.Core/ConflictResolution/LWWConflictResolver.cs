using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.ConflictResolution;

public class LWWConflictResolver<T> : IConflictResolver<T> where T : SyncEntity
{
    public (T? Result, ConflictResolutionAction Action) Resolve(T? local, T incoming)
    {
        if (local is null)
            return (incoming, ConflictResolutionAction.AcceptIncoming);

        // 1) Compare monotonic Version (higher wins)
        if (incoming.Version > local.Version) return (incoming, ConflictResolutionAction.AcceptIncoming);
        if (incoming.Version < local.Version) return (local, ConflictResolutionAction.AcceptLocal);

        // 2) If versions equal, fall back to UpdatedAt (newer wins)
        if (incoming.UpdatedAt > local.UpdatedAt) return (incoming, ConflictResolutionAction.AcceptIncoming);
        if (incoming.UpdatedAt < local.UpdatedAt) return (local, ConflictResolutionAction.AcceptLocal);

        // 3) Fully equal — deterministic choice (prefer incoming)
        return (incoming, ConflictResolutionAction.AcceptIncoming);
    }
}