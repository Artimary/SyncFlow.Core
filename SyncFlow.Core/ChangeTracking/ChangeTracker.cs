using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;
using System;
using System.Text.Json;
using System.Threading.Tasks;

namespace SyncFlow.Core.ChangeTracking
{
    /// <summary>
    /// Механизм отслеживания изменений (компонент C из отчета)
    /// </summary>
    public class ChangeTracker<T> where T : SyncEntity
    {
        private readonly IChangeLogStore _changeLogStore;
        private readonly string _agentId;

        public ChangeTracker(IChangeLogStore changeLogStore, string agentId)
        {
            _changeLogStore = changeLogStore;
            _agentId = agentId;
        }

        public async Task TrackOperationAsync(T entity, OperationType type)
        {
            var payload = JsonSerializer.Serialize(entity);

            var operation = new ChangeOperation
            {
                OperationId = Guid.NewGuid(),
                EntityId = entity.Id,
                EntityType = typeof(T).Name,
                Type = type,
                AgentId = _agentId,
                Timestamp = DateTime.UtcNow,
                EntityVersion = entity.Version,
                Payload = payload
            };

            await _changeLogStore.AppendAsync(operation);
        }
    }
}