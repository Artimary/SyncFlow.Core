using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.Abstractions
{
    // Хранилище журнала изменений (операций)
    public interface IChangeLogStore
    {
        Task AppendAsync(ChangeOperation operation, CancellationToken ct = default);

        // Получить изменения после курсора (инкрементально)
        IAsyncEnumerable<ChangeOperation> GetChangesSinceAsync(
            SyncCursor since,
            int maxBatchSize,
            CancellationToken ct = default);

        // Курсоры по агентам
        Task<SyncCursor> GetCursorAsync(string agentId, CancellationToken ct = default);
        Task SetCursorAsync(string agentId, SyncCursor cursor, CancellationToken ct = default);

        // Идемпотентность
        Task<bool> HasAppliedAsync(Guid operationId, CancellationToken ct = default);

        // Маркировка доставки для mesh
        Task MarkDeliveredAsync(Guid operationId, string targetAgentId, CancellationToken ct = default);
    }
}