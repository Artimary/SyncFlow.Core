using SyncFlow.Core.Models;

namespace SyncFlow.Core.Abstractions;

public interface IPendingConflictStore
{
    Task AddAsync(ConflictRecord record, CancellationToken ct = default);
    Task UpdateAsync(ConflictRecord record, CancellationToken ct = default);
    Task<ConflictRecord?> GetByIdAsync(Guid id, CancellationToken ct = default);
    Task<IEnumerable<ConflictRecord>> GetAllAsync(CancellationToken ct = default);
    Task RemoveAsync(Guid id, CancellationToken ct = default);
    Task<int> CountAsync(CancellationToken ct = default);
}