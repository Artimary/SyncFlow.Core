// using SyncFlow.Core.Abstractions;
// using SyncFlow.Core.ReadModel;

// namespace SyncFlow.Core.Sync;

// public sealed class SyncReadRepository<T> : ISyncReadRepository<T> where T : class, new()
// {
//     private readonly ProjectionCache<T> _projectionCache;
//     private readonly IEntityAdapter<T> _adapter;

//     public SyncReadRepository(
//         ProjectionCache<T> projectionCache,
//         IEntityAdapter<T> adapter)
//     {
//         _projectionCache = projectionCache;
//         _adapter = adapter;
//     }

//     public async Task<T?> GetByIdAsync(Guid id, CancellationToken ct = default)
//     {
//         if (_projectionCache.IsInitialized)
//             return await _projectionCache.GetByIdAsync(id, ct);

//         // Fallback: прямой запрос к БД без загрузки всей таблицы
//         return await _adapter.GetByIdAsync(id);
//     }

//     public async Task<IEnumerable<T>> GetAllAsync(CancellationToken ct = default)
//     {
//         if (_projectionCache.IsInitialized)
//             return await _projectionCache.GetAllAsync(ct);

//         return await _adapter.GetAllAsync();
//     }

//     public async Task<IQueryable<T>> AsQueryableAsync(CancellationToken ct = default)
//     {
//         if (!_projectionCache.IsInitialized)
//             await _projectionCache.InitializeAsync(ct);

//         return _projectionCache.AsQueryable();
//     }
// }

using SyncFlow.Core.Abstractions;

namespace SyncFlow.Core.Sync;

/// <summary>
/// Реализация read-репозитория без использования проекционного кеша.
/// Все операции чтения напрямую обращаются к адаптеру данных (БД).
/// </summary>
/// <typeparam name="T">Тип сущности</typeparam>
public sealed class SyncReadRepository<T> : ISyncReadRepository<T> where T : class
{
    private readonly IEntityAdapter<T> _adapter;

    public SyncReadRepository(IEntityAdapter<T> adapter)
    {
        _adapter = adapter;
    }

    public Task<T?> GetByIdAsync(Guid id, CancellationToken ct = default)
        => _adapter.GetByIdAsync(id);

    public Task<IEnumerable<T>> GetAllAsync(CancellationToken ct = default)
        => _adapter.GetAllAsync();
}