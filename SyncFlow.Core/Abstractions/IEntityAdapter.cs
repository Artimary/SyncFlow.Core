namespace SyncFlow.Core.Abstractions;

public interface IEntityAdapter<T>
{
    Task<T?> GetByIdAsync(Guid id);
    Task<IEnumerable<T>> GetAllAsync();

    Task AddAsync(T entity);
    Task AddRangeAsync(IEnumerable<T> entities, CancellationToken ct = default);

    Task UpdateAsync(T entity);
    Task UpdateRangeAsync(IEnumerable<T> entities, CancellationToken ct = default);

    Task DeleteAsync(Guid id);
    Task DeleteRangeAsync(IEnumerable<Guid> ids, CancellationToken ct = default);

    Task UpsertAsync(T entity, bool exists, CancellationToken ct = default);
    Task DeleteAsync(Guid id, bool exists, CancellationToken ct = default);

    Task<long> GetLastVersionAsync(Guid id);

    Task<IEnumerable<T>> GetByIdsAsync(IEnumerable<Guid> ids, CancellationToken ct = default);
}