using System;

namespace SyncFlow.Core.Models
{
    /// <summary>
    /// Представляет операцию изменения данных (FR-3 из отчета)
    /// </summary>
    public class ChangeOperation
    {
        /// <summary>
        /// Уникальный идентификатор операции (для идемпотентности)
        /// </summary>
        public Guid OperationId { get; set; }

        /// <summary>
        /// ID измененной сущности
        /// </summary>
        public Guid EntityId { get; set; }

        /// <summary>
        /// Тип сущности (например, "Note")
        /// </summary>
        public string EntityType { get; set; } = string.Empty;

        /// <summary>
        /// Тип операции
        /// </summary>
        public OperationType Type { get; set; }

        /// <summary>
        /// ID агента, создавшего изменение
        /// </summary>
        public string AgentId { get; set; } = string.Empty;

        /// <summary>
        /// Время создания операции
        /// </summary>
        public DateTime Timestamp { get; set; }

        /// <summary>
        /// Версия сущности на момент операции
        /// </summary>
        public long EntityVersion { get; set; }

        /// <summary>
        /// JSON-представление сущности
        /// </summary>
        public string Payload { get; set; } = string.Empty;
    }

    public enum OperationType
    {
        Create,
        Update,
        Delete
    }
}