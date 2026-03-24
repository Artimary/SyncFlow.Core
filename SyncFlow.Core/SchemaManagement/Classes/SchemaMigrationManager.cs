using System.Collections.Concurrent;
using System.Text.Json.Nodes;

namespace SyncFlow.Core.SchemaManagement.Classes;

public sealed class SchemaMigrationManager
{
    private readonly ConcurrentDictionary<(string TypeName, int FromVersion), Func<JsonObject, JsonObject>> _steps = new();

    public void RegisterStep(string typeName, int fromVersion, Func<JsonObject, JsonObject> migrate)
        => _steps[(typeName, fromVersion)] = migrate;

    public JsonObject Upgrade(string typeName, int fromVersion, int toVersion, JsonObject payload)
    {
        if (fromVersion > toVersion) throw new InvalidOperationException("Downgrade is not supported.");

        var current = DeepClone(payload);
        for (var v = fromVersion; v < toVersion; v++)
        {
            if (!_steps.TryGetValue((typeName, v), out var step))
                throw new InvalidOperationException($"Missing migration step: {typeName} v{v} -> v{v + 1}");

            current = step(current);
        }

        return current;
    }

    private static JsonObject DeepClone(JsonObject obj)
        => JsonNode.Parse(obj.ToJsonString()) as JsonObject ?? new JsonObject();
}