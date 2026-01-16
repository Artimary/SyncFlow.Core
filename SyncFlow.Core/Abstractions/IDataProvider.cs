using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.Abstractions
{
    // Абстракция доступа к локальной БД для сущностей
    public interface IDataProvider<T> where T : SyncEntity
    {
        Task<T?> GetByIdAsync(Guid id, CancellationToken ct = default);
        Task<bool> ExistsAsync(Guid id, CancellationToken ct = default);
        Task SaveAsync(T entity, CancellationToken ct = default);
        Task SaveBatchAsync(IEnumerable<T> entities, CancellationToken ct = default);

        // Транзакционное применение пакетов
        Task<ISyncDbTransaction> BeginTransactionAsync(CancellationToken ct = default);
    }

    public interface ISyncDbTransaction : IAsyncDisposable
    {
        Task CommitAsync(CancellationToken ct = default);
        Task RollbackAsync(CancellationToken ct = default);
    }
}