using System.Text;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.Sync;

public sealed class EventReplayService
{
    public SyncEntity? Rebuild(Guid entityId, IReadOnlyList<SyncEvent> events, DateTime? asOfUtc = null)
    {
        var ordered = events
            .Where(e => e.EntityId == entityId && (asOfUtc == null || e.OccurredAtUtc <= asOfUtc))
            .OrderBy(e => e.OccurredAtUtc)
            .ToList();

        if (ordered.Count == 0) return null;

        SyncEntity? state = null;
        foreach (var e in ordered)
        {
            state = new SyncEntity
            {
                Id = e.EntityId,
                TypeName = e.TypeName,
                SchemaVersion = e.SchemaVersion,
                PayloadUtf8 = Encoding.UTF8.GetBytes(e.Payload ?? "{}"),
                UpdatedAt = e.OccurredAtUtc,
                IsDeleted = e.Operation == ChangeOperation.Delete
            };
        }

        return state;
    }
}