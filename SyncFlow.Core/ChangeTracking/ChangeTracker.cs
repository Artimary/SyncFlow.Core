using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;
using System;
using System.Text.Json;
using System.Threading.Tasks;

namespace SyncFlow.Core.ChangeTracking
{
    public class ChangeTracker<T> where T : SyncEntity
    {
        private readonly IChangeLogStore _changeLogStore;
        private readonly string _agentId;

        public ChangeTracker(IChangeLogStore changeLogStore, string agentId)
        {
            _changeLogStore = changeLogStore;
            _agentId = agentId;
        }

        // Этот метод вызывается бизнес-логикой (NoteService) при изменении данных
        public async Task TrackOperationAsync(T entity, OperationType type)
        {
            // 1. Формируем "снэпшот" данных для отправки
            var payload = JsonSerializer.Serialize(entity);

            // 2. Создаем операцию изменения (FR-3)
            var operation = new ChangeOperation
            {
                OperationId = Guid.NewGuid(), // Уникальный ID для идемпотентности (FR-6)
                EntityId = entity.Id,         // Global ID (FR-1)
                EntityType = typeof(T).Name,
                Type = type,
                AgentId = _agentId,
                Timestamp = DateTime.UtcNow,
                EntityVersion = entity.Version,
                Payload = payload
            };

            // 3. Сохраняем в журнал (независимо от основной БД)
            await _changeLogStore.SaveOperationAsync(operation);
        }
    }
}