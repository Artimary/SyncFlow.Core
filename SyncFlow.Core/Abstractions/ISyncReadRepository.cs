using SyncFlow.Core.Models;

namespace SyncFlow.Core.Abstractions;

// Queries (read-side)
public interface ISyncReadRepository<T>
{
    Task<T?> GetByIdAsync(Guid id, CancellationToken ct = default);
    Task<IEnumerable<T>> GetAllAsync(CancellationToken ct = default);
}