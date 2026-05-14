using System.Text.Json.Nodes;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Classes;

namespace SyncFlow.Core.ConflictResolution;

public sealed class DynamicConflictResolver
{
    private readonly SchemaMigrationManager _migrations;
    private readonly ILogger<DynamicConflictResolver> _logger;

    public DynamicConflictResolver(
        SchemaMigrationManager migrations,
        ILogger<DynamicConflictResolver>? logger = null)
    {
        _migrations = migrations;
        _logger = logger ?? NullLogger<DynamicConflictResolver>.Instance;
    }

    public SyncEntity Resolve(SyncEntity local, SyncEntity incoming)
    {
        ValidatePair(local, incoming);

        var targetVersion = Math.Max(local.SchemaVersion, incoming.SchemaVersion);
        var winner = ChooseWinner(local, incoming);

        // Tombstone — без парсинга JSON
        if (winner.IsDeleted)
        {
            return winner with { SchemaVersion = targetVersion };
        }

        // Парсим только то, что реально нужно для merge
        var winnerPayload = UpgradePayload(winner, targetVersion, ReferenceEquals(winner, local) ? "local" : "incoming");
        var loser = ReferenceEquals(winner, local) ? incoming : local;
        var loserPayload = UpgradePayload(loser, targetVersion, ReferenceEquals(loser, local) ? "incoming" : "local");

        var merged = winnerPayload.DeepClone() as JsonObject ?? new JsonObject();
        MergeMissingFields(merged, loserPayload);

        return new SyncEntity
        {
            Id = winner.Id,
            TypeName = winner.TypeName,
            SchemaVersion = targetVersion,
            Payload = merged.ToJsonString(),
            UpdatedAt = winner.UpdatedAt,
            IsDeleted = false
        };
    }

    private void ValidatePair(SyncEntity local, SyncEntity incoming)
    {
        if (local.TypeName != incoming.TypeName || local.Id != incoming.Id)
            throw new InvalidOperationException("Conflict resolver expects same entity id/type.");
    }

    private SyncEntity ChooseWinner(SyncEntity local, SyncEntity incoming)
        => incoming.UpdatedAt >= local.UpdatedAt ? incoming : local;

    private JsonObject UpgradePayload(SyncEntity entity, int targetVersion, string side)
    {
        var payload = JsonNode.Parse(entity.Payload) as JsonObject ?? new JsonObject();

        if (entity.SchemaVersion >= targetVersion)
            return payload;

        _logger.LogDebug(
            "Upgrading {Side} {Type} {Id} from v{From} to v{To}",
            side,
            entity.TypeName,
            entity.Id,
            entity.SchemaVersion,
            targetVersion);

        return _migrations.Upgrade(entity.TypeName, entity.SchemaVersion, targetVersion, payload);
    }

    private static void MergeMissingFields(JsonObject target, JsonObject source)
    {
        foreach (var kv in source)
        {
            if (!target.ContainsKey(kv.Key))
                target[kv.Key] = kv.Value?.DeepClone();
        }
    }

    private static JsonObject DeepClone(JsonObject obj)
        => JsonNode.Parse(obj.ToJsonString()) as JsonObject ?? new JsonObject();
}