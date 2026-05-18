using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.ConflictResolution;

public class LWWConflictResolver<T> : IConflictResolver<T> where T : SyncEntity
{
    public T Resolve(T? local, T incoming)
    {
        if (local is null)
            return incoming;

        // 1) Compare monotonic Version (higher wins)
        if (incoming.Version > local.Version) return incoming;
        if (incoming.Version < local.Version) return local;

        // 2) If versions equal, fall back to UpdatedAt (newer wins)
        if (incoming.UpdatedAt > local.UpdatedAt) return incoming;
        if (incoming.UpdatedAt < local.UpdatedAt) return local;

        // 3) Fully equal — deterministic choice (prefer incoming)
        return incoming;
    }
}