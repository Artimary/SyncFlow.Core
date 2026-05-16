using SyncFlow.Core.Abstractions;
using SyncFlow.Core.ReadModel;

namespace SyncFlow.Core.Sync;

public sealed class SyncReadRepository<T> : ISyncReadRepository<T> where T : class, new()
{
    private readonly ProjectionCache<T> _projectionCache;
    private readonly IEntityAdapter<T> _adapter;

    public SyncReadRepository(
        ProjectionCache<T> projectionCache,
        IEntityAdapter<T> adapter)
    {
        _projectionCache = projectionCache;
        _adapter = adapter;
    }

    public async Task<T?> GetByIdAsync(Guid id, CancellationToken ct = default)
    {
        if (_projectionCache.IsInitialized)
            return await _projectionCache.GetByIdAsync(id, ct);

        await _projectionCache.InitializeAsync(ct);
        return await _projectionCache.GetByIdAsync(id, ct);
    }

    public async Task<IEnumerable<T>> GetAllAsync(CancellationToken ct = default)
    {
        if (!_projectionCache.IsInitialized)
            await _projectionCache.InitializeAsync(ct);

        return await _projectionCache.GetAllAsync(ct);
    }

    public async Task<IQueryable<T>> AsQueryableAsync(CancellationToken ct = default)
    {
        if (!_projectionCache.IsInitialized)
            await _projectionCache.InitializeAsync(ct);

        return _projectionCache.AsQueryable();
    }
}