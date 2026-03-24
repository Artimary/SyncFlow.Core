using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.ConflictResolution;

public class LWWConflictResolver : IConflictResolver<SyncEntity>
{
    public SyncEntity Resolve(SyncEntity? local, SyncEntity incoming)
    {
        // Если локальной версии нет, входящая побеждает (это новая запись)
        if (local is null)
        {
            return incoming;
        }

        // Если временные метки равны, используем ID для детерминизма
        if (incoming.UpdatedAt == local.UpdatedAt)
        {
            return incoming.Id.CompareTo(local.Id) > 0 ? incoming : local;
        }

        // Побеждает версия с более поздней датой обновления (Last Write Wins)
        return incoming.UpdatedAt > local.UpdatedAt ? incoming : local;
    }
}