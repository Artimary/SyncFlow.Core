using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.ConflictResolution;

public class LWWConflictResolver<T> : IConflictResolver<T> where T : SyncEntity
{
    public T Resolve(T? local, T incoming)
    {
        // Если локальной версии нет, входящая побеждает (новая запись)
        if (local is null)
            return incoming;

        // Last Write Wins
        if (incoming.UpdatedAt > local.UpdatedAt)
            return incoming;

        if (incoming.UpdatedAt < local.UpdatedAt)
            return local;

        // При равных timestamp — детерминированно выбираем входящую
        return incoming;
    }
}