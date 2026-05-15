using SyncFlow.Core.Models;

namespace SyncFlow.Core.Abstractions;

// Commands (write-side)
public interface ISyncCommandRepository<T>
{
    Task AddAsync(T entity, CancellationToken ct = default);
    Task UpdateAsync(T entity, CancellationToken ct = default);
    Task DeleteAsync(Guid id, CancellationToken ct = default);
    Task ApplyIncomingAsync(SyncEntity incoming, CancellationToken ct = default);
}
