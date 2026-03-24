using SyncFlow.Core.Models;
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace SyncFlow.Core.Abstractions
{
    /// <summary>
    /// Интерфейс хранилища журнала изменений (компонент C из отчета)
    /// </summary>
    public interface IChangeLogStore
    {
        /// <summary>
        /// Добавить операцию в журнал изменений
        /// </summary>
        Task AppendAsync(ChangeOperation operation, CancellationToken cancellationToken = default);

        /// <summary>
        /// Получить изменения начиная с указанного курсора
        /// </summary>
        Task<IEnumerable<ChangeOperation>> GetChangesSinceAsync(SyncCursor cursor, int limit = 100, CancellationToken cancellationToken = default);

        /// <summary>
        /// Получить текущий курсор синхронизации для указанного агента
        /// </summary>
        Task<SyncCursor?> GetCursorAsync(string agentId, CancellationToken cancellationToken = default);

        /// <summary>
        /// Сохранить курсор синхронизации
        /// </summary>
        Task SetCursorAsync(string agentId, SyncCursor cursor, CancellationToken cancellationToken = default);

        /// <summary>
        /// Проверить, была ли уже применена операция (для идемпотентности)
        /// </summary>
        Task<bool> HasAppliedAsync(Guid operationId, CancellationToken cancellationToken = default);

        /// <summary>
        /// Отметить операцию как доставленную определенному агенту (для mesh)
        /// </summary>
        Task MarkDeliveredAsync(Guid operationId, string targetAgentId, CancellationToken cancellationToken = default);
    }
}