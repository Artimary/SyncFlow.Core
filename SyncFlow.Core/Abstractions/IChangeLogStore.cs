using SyncFlow.Core.Models;

namespace SyncFlow.Core.Abstractions;

public interface IChangeLogStore
{
    Task SaveBatchAsync(ChangeBatch batch, CancellationToken ct = default);
    
    Task<IEnumerable<ChangeBatch>> GetChangesSinceAsync(string remoteAgentId, DateTime since, CancellationToken ct = default);
    
    Task<IEnumerable<ChangeBatch>> GetChangesSinceAsync(string remoteAgentId, DateTime since, int maxChanges, CancellationToken ct = default);

    Task<SyncCursor?> GetCursorAsync(string remoteAgentId, CancellationToken ct = default);
    
    Task SetCursorAsync(string remoteAgentId, SyncCursor cursor, CancellationToken ct = default);

    Task<bool> HasAppliedAsync(Guid batchId, CancellationToken ct = default);
    
    Task MarkDeliveredAsync(string remoteAgentId, Guid batchId, CancellationToken ct = default);

    Task<SyncEntity?> GetLastDeletedStateAsync(Guid entityId, CancellationToken ct = default);

    Task<SyncEntity?> RebuildEntityStateAsync(Guid entityId, DateTime asOfUtc, CancellationToken ct = default);

    // optional cleanup of old batches (keep only last N days/entries)
    Task<int> CleanupOlderThanAsync(DateTime olderThan, CancellationToken ct = default);
}