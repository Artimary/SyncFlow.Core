namespace SyncFlow.Core.Abstractions;

public interface IEntityAdapter<T>
{
    Task<T?> GetByIdAsync(Guid id);
    // ← ADD: Batch read by IDs (with fallback to sequential reads if not implemented)
    Task<IEnumerable<T>> GetByIdsAsync(IEnumerable<Guid> ids, CancellationToken ct = default);
    
    Task<IEnumerable<T>> GetAllAsync();
    Task AddAsync(T entity);
    Task UpdateAsync(T entity);
    Task DeleteAsync(Guid id, bool exists = true, CancellationToken ct = default);

    Task AddRangeAsync(IEnumerable<T> entities, CancellationToken ct = default);

    Task UpdateRangeAsync(IEnumerable<T> entities, CancellationToken ct = default);

    Task DeleteAsync(Guid id);
    Task DeleteRangeAsync(IEnumerable<Guid> ids, CancellationToken ct = default);

    Task UpsertAsync(T entity, bool exists, CancellationToken ct = default);

    Task RestoreAsync(Guid id, byte[] payload, CancellationToken ct = default);

    Task<long> GetLastVersionAsync(Guid id);
    Task<long> GetVersionAsync(Guid id, CancellationToken ct = default);
}