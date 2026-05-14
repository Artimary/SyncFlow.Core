using System.Text.Json;
using System.Text.Json.Nodes;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Interfaces;

namespace SyncFlow.Core.SchemaManagement.Classes;

public sealed class DynamicEntityMapper : IDynamicEntityMapper
{
    public SyncEntity ToSyncEntity(string typeName, int schemaVersion, object model, Guid? id = null, DateTime? updatedAtUtc = null)
    {
        byte[] payloadUtf8 = model switch
        {
            JsonObject jo => JsonSerializer.SerializeToUtf8Bytes(jo),
            JsonNode node => JsonSerializer.SerializeToUtf8Bytes(node),
            _ => JsonSerializer.SerializeToUtf8Bytes(model)
        };

        return new SyncEntity
        {
            Id = id ?? Guid.NewGuid(),
            TypeName = typeName,
            SchemaVersion = schemaVersion,
            PayloadUtf8 = payloadUtf8,
            UpdatedAt = updatedAtUtc ?? DateTime.UtcNow
        };
    }

    public JsonObject ToJsonObject(SyncEntity entity)
    {
        var node = JsonNode.Parse(entity.PayloadUtf8);
        return node as JsonObject ?? new JsonObject();
    }

    public T ToModel<T>(SyncEntity entity)
        => JsonSerializer.Deserialize<T>(entity.PayloadUtf8)!;
}