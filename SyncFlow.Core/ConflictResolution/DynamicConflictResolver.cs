using System.Text.Json.Nodes;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Classes;

namespace SyncFlow.Core.ConflictResolution;

public sealed class DynamicConflictResolver
{
    private readonly SchemaMigrationManager _migrations;

    public DynamicConflictResolver(SchemaMigrationManager migrations)
    {
        _migrations = migrations;
    }

    public SyncEntity Resolve(SyncEntity local, SyncEntity incoming)
    {
        if (local.TypeName != incoming.TypeName || local.Id != incoming.Id)
            throw new InvalidOperationException("Conflict resolver expects same entity id/type.");

        var targetVersion = Math.Max(local.SchemaVersion, incoming.SchemaVersion);

        var localJson = JsonNode.Parse(local.Payload) as JsonObject ?? new JsonObject();
        var incomingJson = JsonNode.Parse(incoming.Payload) as JsonObject ?? new JsonObject();

        if (local.SchemaVersion < targetVersion)
            localJson = _migrations.Upgrade(local.TypeName, local.SchemaVersion, targetVersion, localJson);

        if (incoming.SchemaVersion < targetVersion)
            incomingJson = _migrations.Upgrade(incoming.TypeName, incoming.SchemaVersion, targetVersion, incomingJson);

        var winnerIsIncoming = incoming.UpdatedAt >= local.UpdatedAt;
        var merged = winnerIsIncoming ? DeepClone(incomingJson) : DeepClone(localJson);

        // Политика LWW на уровне документа + дозаполнение отсутствующих полей
        foreach (var kv in (winnerIsIncoming ? localJson : incomingJson))
        {
            if (!merged.ContainsKey(kv.Key))
                merged[kv.Key] = kv.Value?.DeepClone();
        }

        return new SyncEntity
        {
            Id = local.Id,
            TypeName = local.TypeName,
            SchemaVersion = targetVersion,
            Payload = merged.ToJsonString(),
            UpdatedAt = winnerIsIncoming ? incoming.UpdatedAt : local.UpdatedAt,
            IsDeleted = local.IsDeleted || incoming.IsDeleted
        };
    }

    private static JsonObject DeepClone(JsonObject obj)
        => JsonNode.Parse(obj.ToJsonString()) as JsonObject ?? new JsonObject();
}