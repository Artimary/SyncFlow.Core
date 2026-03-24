using SyncFlow.Core.Models;

namespace SyncFlow.Core.Abstractions;

public interface IEventStore
{
    Task AppendAsync(SyncEvent @event, CancellationToken ct = default);
    Task<IReadOnlyList<SyncEvent>> ReadEntityStreamAsync(Guid entityId, CancellationToken ct = default);
    Task<IReadOnlyList<SyncEvent>> ReadSinceAsync(string remoteAgentId, DateTime sinceUtc, CancellationToken ct = default);
    Task<bool> ContainsAsync(Guid eventId, CancellationToken ct = default);
}