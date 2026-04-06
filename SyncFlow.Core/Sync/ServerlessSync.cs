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

    // Новый метод с полной валидацией и return value
    public async Task<ServerlessSyncResponse> HandleIncomingAsync(
        string agentId,
        IEnumerable<SyncEntity> incomingDelta,
        ConflictMode mode,
        CancellationToken ct = default)
    {
        var validationErrors = new List<string>();
        var merged = new List<SyncEntity>();
        var conflicts = new List<(string TypeName, Guid Id, string Reason)>();

        if (incomingDelta is null)
        {
            return new ServerlessSyncResponse(
                Merged: merged.AsReadOnly(),
                ValidationErrors: new[] { "IncomingDelta is null" },
                Conflicts: conflicts.AsReadOnly());
        }

        foreach (var incoming in incomingDelta)
        {
            if (incoming is null)
            {
                validationErrors.Add("Incoming entity is null");
                continue;
            }

            if (string.IsNullOrWhiteSpace(incoming.TypeName))
            {
                validationErrors.Add("Incoming entity TypeName is empty");
                continue;
            }

            // === Шаг 1: Валидация payload + схемы ===
            JsonObject payload;
            try
            {
                var payloadText = string.IsNullOrWhiteSpace(incoming.Payload) ? "{}" : incoming.Payload;
                payload = JsonNode.Parse(payloadText) as JsonObject ?? new JsonObject();
            }
            catch (Exception ex)
            {
                validationErrors.Add($"Invalid JSON payload for {incoming.TypeName}: {ex.Message}");
                continue;
            }

            if (!_schemaManager.TryValidate(incoming.TypeName, incoming.SchemaVersion, payload, out var validationMsgs))
            {
                if (validationMsgs is not null && validationMsgs.Count > 0)
                {
                    foreach (var msg in validationMsgs)
                    {
                        validationErrors.Add(
                            $"Validation failed for {incoming.TypeName} v{incoming.SchemaVersion}: {msg}");
                    }
                }
                else
                {
                    validationErrors.Add(
                        $"Validation failed for {incoming.TypeName} v{incoming.SchemaVersion}");
                }
                continue;
            }

            // === Шаг 2: Проверка конфликтов с локальной версией ===
            var local = await _mainStore.GetByIdAsync(incoming.Id);

            // Нет локальной версии -> просто применяем (если не Manual-mode)
            if (local is null)
            {
                if (mode == ConflictMode.Manual)
                {
                    // В Manual-mode даже новые сущности ждут подтверждения
                    _incomingLog.AddDetected(incoming, null, "New entity awaiting approval");
                    conflicts.Add((incoming.TypeName, incoming.Id, "New entity: manual approval required"));
                }
                else
                {
                    await ApplyAsync(incoming);
                    merged.Add(incoming);
                }
                continue;
            }

            // === Шаг 3: Обнаружение конфликта ===
            var conflict = local.UpdatedAt != incoming.UpdatedAt
                        || local.Payload != incoming.Payload
                        || local.SchemaVersion != incoming.SchemaVersion;

            if (!conflict)
            {
                // Нет конфликта, данные идентичны
                continue;
            }

            // === Шаг 4: Разрешение конфликта ===
            if (mode == ConflictMode.Manual)
            {
                var conflictNote = $"Manual resolution required";
                _incomingLog.AddDetected(incoming, local, conflictNote);
                conflicts.Add((incoming.TypeName, incoming.Id, "Manual conflict: awaiting resolution"));
                continue; // В main store НЕ пишем
            }

            // Auto-mode: автоматическое разрешение
            var resolved = _resolver.Resolve(local, incoming);
            await ApplyAsync(resolved);
            merged.Add(resolved);
            var autoResolveNote = $"Auto resolved (incoming: {incoming.UpdatedAt}, local: {local.UpdatedAt})";
            _incomingLog.AddDetected(incoming, local, autoResolveNote);
            _incomingLog.MarkResolved(incoming.TypeName, incoming.Id, "Resolved automatically");
        }

        return new ServerlessSyncResponse(
            Merged: merged.AsReadOnly(),
            ValidationErrors: validationErrors.AsReadOnly(),
            Conflicts: conflicts.AsReadOnly());
    }

    // Старый метод для обратной совместимости (без agentId)
    public async Task HandleIncomingAsync(
        IEnumerable<SyncEntity> incomingDelta,
        ConflictMode mode,
        CancellationToken ct = default)
    {
        await HandleIncomingAsync("default-agent", incomingDelta, mode, ct);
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

        if (exists is null)
            await _mainStore.AddAsync(entity);
        else
            await _mainStore.UpdateAsync(entity);
    }
}