namespace SyncFlow.Core.Abstractions;

public interface IBatchEntityAdapter<T>
{
    Task AddRangeAsync(IEnumerable<T> entities, CancellationToken ct = default);
    Task UpdateRangeAsync(IEnumerable<T> entities, CancellationToken ct = default);
    Task DeleteRangeAsync(IEnumerable<Guid> ids, CancellationToken ct = default);
    Task SaveChangesAsync(CancellationToken ct = default);
}