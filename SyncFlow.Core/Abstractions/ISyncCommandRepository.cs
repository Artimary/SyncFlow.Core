using SyncFlow.Core.Models;

namespace SyncFlow.Core.Abstractions;

// Commands (write-side)
public interface ISyncCommandRepository<T>
{
    Task AddAsync(T entity, CancellationToken ct = default);
    Task AddRangeAsync(IEnumerable<T> entities, CancellationToken ct = default);

    Task UpdateAsync(T entity, CancellationToken ct = default);
    Task UpdateRangeAsync(IEnumerable<T> entities, CancellationToken ct = default);

    Task DeleteAsync(Guid id, CancellationToken ct = default);
    Task DeleteRangeAsync(IEnumerable<Guid> ids, CancellationToken ct = default);

    Task ApplyIncomingAsync(SyncEntity incoming, CancellationToken ct = default);
    Task ApplyIncomingBatchAsync(IEnumerable<SyncEntity> incoming, CancellationToken ct = default);
}