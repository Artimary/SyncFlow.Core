using System;

namespace SyncFlow.Core.Models
{
    public abstract class SyncEntity
    {
        // Глобальный идентификатор сущности (одинаков на всех агентах)
        public Guid GlobalId { get; set; }

        // Версия сущности (монотонно возрастает при каждом изменении)
        public long Version { get; set; }

        // Метаданные последнего изменения
        public DateTimeOffset LastModified { get; set; }
        public string LastModifiedByAgentId { get; set; } = string.Empty;

        // Мягкое удаление (tombstone)
        public bool IsDeleted { get; set; }

        // Статус для синхронизации
        public SyncStatus Status { get; set; } = SyncStatus.Pending;
    }

    public enum SyncStatus
    {
        Pending,
        Synced,
        Conflict
    }
}