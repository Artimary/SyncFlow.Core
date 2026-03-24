using System.Text.Json.Nodes;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.SchemaManagement.Interfaces;

public interface IDynamicEntityMapper
{
    SyncEntity ToSyncEntity(string typeName, int schemaVersion, object model, Guid? id = null, DateTime? updatedAtUtc = null);
    JsonObject ToJsonObject(SyncEntity entity);
    T ToModel<T>(SyncEntity entity);
}