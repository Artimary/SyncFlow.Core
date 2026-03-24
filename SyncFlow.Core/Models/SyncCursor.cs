using System;

namespace SyncFlow.Core.Models
{
    /// <summary>
    /// Курсор синхронизации для инкрементальной выборки (FR-4 из отчета)
    /// </summary>
    public class SyncCursor
    {
        /// <summary>
        /// Время последней синхронизации
        /// </summary>
        public DateTime LastSyncTime { get; set; }

        /// <summary>
        /// Последняя обработанная версия
        /// </summary>
        public long LastVersion { get; set; }

        /// <summary>
        /// ID последней обработанной операции
        /// </summary>
        public Guid? LastOperationId { get; set; }
    }
}