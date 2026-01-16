using System;
using System.Collections.Generic;

namespace SyncFlow.Core.Models
{
    public class ChangeOperation
    {
        // Идентификатор операции (для идемпотентности)
        public Guid OperationId { get; set; } = Guid.NewGuid();

        // Сущность и тип операции
        public Guid EntityId { get; set; }
        public string EntityType { get; set; } = string.Empty;
        public OperationType Type { get; set; }

        // Версия сущности на момент операции
        public long EntityVersion { get; set; }

        // Источник и время
        public string SourceAgentId { get; set; } = string.Empty;
        public DateTimeOffset Timestamp { get; set; } = DateTimeOffset.UtcNow;

        // Полезная нагрузка — snapshot в JSON
        public string PayloadJson { get; set; } = string.Empty;

        // Для mesh: отмечаем, кому уже доставлено
        public HashSet<string> DeliveredToAgents { get; set; } = new();
    }

    public enum OperationType
    {
        Create,
        Update,
        Delete
    }
}