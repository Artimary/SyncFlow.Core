using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.ConflictResolution
{
    public class LWWConflictResolver<T> : IConflictResolver<T> where T : SyncEntity
    {
        public T Resolve(T? local, T incoming)
        {
            if (local == null) return incoming;
            if (incoming.LastModified > local.LastModified) return incoming;
            if (incoming.LastModified == local.LastModified && incoming.Version > local.Version) return incoming;
            return local;
        }
    }
}