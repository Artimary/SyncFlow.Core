using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.ChangeTracking;

public class ChangeTracker
{
    private readonly IChangeLogStore _changeLogStore;

    public ChangeTracker(IChangeLogStore changeLogStore)
    {
        _changeLogStore = changeLogStore;
    }

    public async Task TrackChangeAsync(SyncEntity entity, ChangeOperation operation)
    {
        // Учитываем операцию удаления в состоянии сущности
        var entityState = entity with 
        { 
            IsDeleted = (operation == ChangeOperation.Delete),
            UpdatedAt = DateTime.UtcNow 
        };

        var batch = new ChangeBatch
        {
            Id = Guid.NewGuid(),
            Timestamp = DateTime.UtcNow,
            Changes = new List<SyncEntity> { entityState }
        };

        await _changeLogStore.SaveBatchAsync(batch);
    }
}