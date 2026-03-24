using System.Text.Json.Nodes;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.SchemaManagement.Interfaces;

public interface ISchemaManager
{
    SchemaDefinition Register<T>(int version = 1, string? typeName = null);
    SchemaDefinition Register(Type clrType, int version = 1, string? typeName = null);
    void Register(SchemaDefinition definition);

    SchemaDefinition? Get(string typeName, int? version = null);
    int? GetLatestVersion(string typeName);

    bool TryValidate(string typeName, int version, JsonObject payload, out IReadOnlyList<string> errors);
}