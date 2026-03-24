using System.Text.Json.Nodes;
using SyncFlow.Core.ChangeTracking;
using SyncFlow.Core.ConflictResolution;
using SyncFlow.Core.Models;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.SchemaManagement.Classes;
using SyncFlow.Core.SchemaManagement.Interfaces;

namespace SyncFlow.Core.Sync;

public sealed record ServerlessSyncRequest(
    string AgentId,
    IReadOnlyList<SyncEntity> LocalHead,
    IReadOnlyList<SyncEntity> IncomingDelta,
    ConflictMode ConflictMode = ConflictMode.Auto);

public sealed record ServerlessSyncResponse(
    IReadOnlyList<SyncEntity> Merged,
    IReadOnlyList<string> ValidationErrors,
    IReadOnlyList<(string TypeName, Guid Id, string Reason)> Conflicts);

public enum ConflictMode { Manual = 0, Auto = 1 }

public sealed record PendingConflictDto(
    Guid EntityId,
    string TypeName,
    DateTime ReceivedAtUtc,
    string? Note);

public sealed class ServerlessSync
{
    private readonly ISchemaManager _schemaManager;
    private readonly DynamicConflictResolver _resolver;
    private readonly IncomingLog _incomingLog;
    private readonly IEntityAdapter<SyncEntity> _mainStore;

    public ServerlessSync(
        ISchemaManager schemaManager,
        DynamicConflictResolver resolver,
        IncomingLog incomingLog,
        IEntityAdapter<SyncEntity> mainStore)
    {
        _schemaManager = schemaManager;
        _resolver = resolver;
        _incomingLog = incomingLog;
        _mainStore = mainStore;
    }

    public async Task HandleIncomingAsync(IEnumerable<SyncEntity> incomingDelta, ConflictMode mode, CancellationToken ct = default)
    {
        foreach (var incoming in incomingDelta)
        {
            var payload = JsonNode.Parse(incoming.Payload) as JsonObject ?? new JsonObject();
            if (!_schemaManager.TryValidate(incoming.TypeName, incoming.SchemaVersion, payload, out _))
                continue;

            var local = await _mainStore.GetByIdAsync(incoming.Id);

            // нет локальной версии -> просто применяем
            if (local is null)
            {
                await ApplyAsync(incoming);
                continue;
            }

            // конфликт (упрощенно)
            var conflict = local.UpdatedAt != incoming.UpdatedAt || local.Payload != incoming.Payload || local.SchemaVersion != incoming.SchemaVersion;
            if (!conflict)
                continue;

            if (mode == ConflictMode.Manual)
            {
                _incomingLog.AddDetected(incoming, local, "Manual resolution required");
                continue; // в main store НЕ пишем
            }

            var resolved = _resolver.Resolve(local, incoming);
            await ApplyAsync(resolved);
            _incomingLog.AddDetected(incoming, local, "Auto resolved");
            _incomingLog.MarkResolved(incoming.TypeName, incoming.Id, "Resolved automatically");
        }
    }

    public IReadOnlyList<PendingConflictDto> GetPendingConflicts()
        => _incomingLog.GetDetected()
            .Select(x => new PendingConflictDto(x.EntityId, x.TypeName, x.ReceivedAtUtc, x.Note))
            .ToList();

    public async Task<bool> ResolveManualAsync(string typeName, Guid id, bool useIncoming)
    {
        if (!_incomingLog.TryGet(typeName, id, out var entry) || entry is null)
            return false;

        var local = await _mainStore.GetByIdAsync(id);

        if (useIncoming)
            await ApplyAsync(entry.Incoming);
        else if (local is not null)
            await ApplyAsync(local);

        _incomingLog.MarkResolved(typeName, id, useIncoming ? "Manual: incoming selected" : "Manual: local selected");
        return true;
    }

    private async Task ApplyAsync(SyncEntity entity)
    {
        var exists = await _mainStore.GetByIdAsync(entity.Id);
        if (entity.IsDeleted)
        {
            await _mainStore.DeleteAsync(entity.Id);
            return;
        }

        if (exists is null) await _mainStore.AddAsync(entity);
        else await _mainStore.UpdateAsync(entity);
    }
}