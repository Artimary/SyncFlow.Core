using System;

namespace SyncFlow.Core.Models
{
    // Курсор для инкрементальной синхронизации
    public record SyncCursor(DateTimeOffset Timestamp, long Sequence);
}