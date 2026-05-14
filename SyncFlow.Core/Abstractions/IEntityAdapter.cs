namespace SyncFlow.Core.Abstractions;

public interface IEntityAdapter<T>
{
    Task<T?> GetByIdAsync(Guid id);
    Task<IEnumerable<T>> GetAllAsync();

    Task AddAsync(T entity);
    Task UpdateAsync(T entity);
    Task DeleteAsync(Guid id);
    Task UpsertAsync(T entity, bool exists, CancellationToken ct = default);
    Task DeleteAsync(Guid id, bool exists, CancellationToken ct = default);

    Task<long> GetLastVersionAsync(Guid id);
}