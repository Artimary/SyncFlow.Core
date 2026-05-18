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