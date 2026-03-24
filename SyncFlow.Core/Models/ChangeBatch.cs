using System;
using System.Collections.Generic;

namespace SyncFlow.Core.Models
{
    public class ChangeBatch
    {
        public Guid BatchId { get; set; } = Guid.NewGuid();
        public string SourceAgentId { get; set; } = string.Empty;
        public DateTimeOffset CreatedAt { get; set; } = DateTimeOffset.UtcNow;
        public IReadOnlyList<ChangeOperation> Operations { get; set; } = Array.Empty<ChangeOperation>();
        public List<ChangeOperation> Changes { get; set; } = new();
    }
}