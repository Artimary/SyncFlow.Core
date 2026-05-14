using System.Text.Json;
using System.Text.Json.Nodes;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Interfaces;

namespace SyncFlow.Core.SchemaManagement.Classes;

public sealed class DynamicEntityMapper : IDynamicEntityMapper
{
    public SyncEntity ToSyncEntity(string typeName, int schemaVersion, object model, Guid? id = null, DateTime? updatedAtUtc = null)
    {
        string payload = model switch
        {
            JsonObject jo => jo.ToJsonString(),
            JsonNode node => node.ToJsonString(),
            _ => JsonSerializer.Serialize(model)
        };

        return new SyncEntity
        {
            Id = id ?? Guid.NewGuid(),
            TypeName = typeName,
            SchemaVersion = schemaVersion,
            Payload = payload,
            UpdatedAt = updatedAtUtc ?? DateTime.UtcNow
        };
    }

    public JsonObject ToJsonObject(SyncEntity entity)
    {
        var node = JsonNode.Parse(entity.Payload);
        return node as JsonObject ?? new JsonObject();
    }

    public T ToModel<T>(SyncEntity entity)
        => JsonSerializer.Deserialize<T>(entity.Payload)!;
}