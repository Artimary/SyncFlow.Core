using System;

namespace SyncFlow.Core.Models
{
    /// <summary>
    /// Базовая модель синхронизируемой сущности (FR-1 из отчета)
    /// </summary>
    public abstract class SyncEntity
    {
        /// <summary>
        /// Глобальный идентификатор (одинаковый на всех агентах)
        /// </summary>
        public Guid Id { get; set; }

        /// <summary>
        /// Версия для разрешения конфликтов
        /// </summary>
        public long Version { get; set; }

        /// <summary>
        /// Время последнего изменения
        /// </summary>
        public DateTime LastModified { get; set; }

        /// <summary>
        /// Флаг мягкого удаления
        /// </summary>
        public bool IsDeleted { get; set; }
    }
}