using System.Text.Json.Nodes;

namespace SyncFlow.Core.Models;

public sealed class SchemaDefinition
{
    public string TypeName { get; set; } = string.Empty;
    public int Version { get; set; } = 1;
    public string? ClrTypeName { get; set; }
    public DateTime CreatedAtUtc { get; set; } = DateTime.UtcNow;

    public Dictionary<string, SchemaFieldDefinition> Fields { get; set; }
        = new(StringComparer.OrdinalIgnoreCase);
}

public sealed class SchemaFieldDefinition
{
    public SchemaFieldType Type { get; set; } = SchemaFieldType.Any;
    public bool IsRequired { get; set; }
    public bool IsArray { get; set; }
    public string? ReferencedTypeName { get; set; }
    public string? ClrTypeName { get; set; }
    public JsonNode? DefaultValue { get; set; }
}

public enum SchemaFieldType
{
    Any,
    String,
    Boolean,
    Int64,
    Double,
    Decimal,
    DateTime,
    Guid,
    Object
}