using System.Collections.Concurrent;
using System.Reflection;
using System.Text.Json.Nodes;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Interfaces;

namespace SyncFlow.Core.SchemaManagement.Classes;

public sealed class SchemaRegistry : ISchemaManager
{
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<int, SchemaDefinition>> _schemas = new();
    private static readonly NullabilityInfoContext Nullability = new();

    public SchemaDefinition Register<T>(int version = 1, string? typeName = null)
        => Register(typeof(T), version, typeName);

    public SchemaDefinition Register(Type clrType, int version = 1, string? typeName = null)
    {
        var schema = AnalyzeType(clrType, version, typeName);
        Register(schema);
        return schema;
    }

    public void Register(SchemaDefinition definition)
    {
        var key = NormalizeTypeName(definition.TypeName);
        definition.TypeName = key;

        var versions = _schemas.GetOrAdd(key, _ => new ConcurrentDictionary<int, SchemaDefinition>());
        versions[definition.Version] = definition;
    }

    public SchemaDefinition? Get(string typeName, int? version = null)
    {
        var key = NormalizeTypeName(typeName);

        if (!_schemas.TryGetValue(key, out var versions) || versions.Count == 0)
            return null;

        if (version.HasValue)
            return versions.GetValueOrDefault(version.Value);

        var maxVersion = versions.Keys.Max();
        return versions.GetValueOrDefault(maxVersion);
    }

    public int? GetLatestVersion(string typeName)
    {
        var key = NormalizeTypeName(typeName);

        if (!_schemas.TryGetValue(key, out var versions) || versions.Count == 0)
            return null;

        return versions.Keys.Max();
    }

    public bool TryValidate(string typeName, int version, JsonObject payload, out IReadOnlyList<string> errors)
    {
        var list = new List<string>();
        var schema = Get(typeName, version);

        if (schema is null)
        {
            errors = [$"Schema '{NormalizeTypeName(typeName)}' v{version} is not registered."];
            return false;
        }

        foreach (var (fieldName, fieldDef) in schema.Fields)
        {
            var hasField = payload.TryGetPropertyValue(fieldName, out var node);

            if (fieldDef.IsRequired && !hasField)
            {
                list.Add($"Missing required field: {fieldName}");
                continue;
            }

            if (!hasField || node is null) continue;

            if (!IsNodeCompatible(node, fieldDef))
                list.Add($"Field '{fieldName}' has incompatible type.");
        }

        errors = list;
        return list.Count == 0;
    }

    private static SchemaDefinition AnalyzeType(Type clrType, int version, string? typeName)
    {
        var schema = new SchemaDefinition
        {
            TypeName = NormalizeTypeName(typeName ?? clrType.FullName ?? clrType.Name),
            Version = version,
            ClrTypeName = clrType.AssemblyQualifiedName
        };

        foreach (var p in clrType.GetProperties(BindingFlags.Public | BindingFlags.Instance))
        {
            if (!p.CanRead) continue;

            var isNullable = IsNullable(p);
            var (fieldType, isArray, refType, clrName) = MapPropertyType(p.PropertyType);

            schema.Fields[p.Name] = new SchemaFieldDefinition
            {
                Type = fieldType,
                IsArray = isArray,
                IsRequired = !isNullable,
                ReferencedTypeName = refType,
                ClrTypeName = clrName
            };
        }

        return schema;
    }

    private static bool IsNullable(PropertyInfo p)
    {
        if (!p.PropertyType.IsValueType)
        {
            // thread-safe
            var nullability = new NullabilityInfoContext();
            return nullability.Create(p).WriteState == NullabilityState.Nullable;
        }

        return Nullable.GetUnderlyingType(p.PropertyType) is not null;
    }

    private static (SchemaFieldType fieldType, bool isArray, string? refType, string clrTypeName) MapPropertyType(Type type)
    {
        var clrType = Nullable.GetUnderlyingType(type) ?? type;

        if (clrType != typeof(string) && typeof(System.Collections.IEnumerable).IsAssignableFrom(clrType) && clrType.IsGenericType)
        {
            var elementType = clrType.GetGenericArguments()[0];
            var mapped = MapPropertyType(elementType);
            return (mapped.fieldType, true, mapped.refType, clrType.FullName ?? clrType.Name);
        }

        if (clrType == typeof(string)) return (SchemaFieldType.String, false, null, clrType.FullName!);
        if (clrType == typeof(bool)) return (SchemaFieldType.Boolean, false, null, clrType.FullName!);
        if (clrType == typeof(int) || clrType == typeof(long) || clrType == typeof(short))
            return (SchemaFieldType.Int64, false, null, clrType.FullName!);
        if (clrType == typeof(float) || clrType == typeof(double))
            return (SchemaFieldType.Double, false, null, clrType.FullName!);
        if (clrType == typeof(decimal)) return (SchemaFieldType.Decimal, false, null, clrType.FullName!);
        if (clrType == typeof(DateTime) || clrType == typeof(DateTimeOffset))
            return (SchemaFieldType.DateTime, false, null, clrType.FullName!);
        if (clrType == typeof(Guid)) return (SchemaFieldType.Guid, false, null, clrType.FullName!);

        if (!clrType.IsPrimitive && !clrType.IsEnum)
            return (SchemaFieldType.Object, false, clrType.Name, clrType.FullName ?? clrType.Name);

        return (SchemaFieldType.Any, false, null, clrType.FullName ?? clrType.Name);
    }

    private static bool IsNodeCompatible(JsonNode node, SchemaFieldDefinition field)
    {
        if (field.IsArray) return node is JsonArray;

        return field.Type switch
        {
            SchemaFieldType.Any => true,
            SchemaFieldType.String => node is JsonValue v && v.TryGetValue<string>(out _),
            SchemaFieldType.Boolean => node is JsonValue vb && vb.TryGetValue<bool>(out _),
            SchemaFieldType.Int64 => node is JsonValue vi && (vi.TryGetValue<int>(out _) || vi.TryGetValue<long>(out _)),
            SchemaFieldType.Double => node is JsonValue vd && (vd.TryGetValue<double>(out _) || vd.TryGetValue<float>(out _)),
            SchemaFieldType.Decimal => node is JsonValue vm && vm.TryGetValue<decimal>(out _),
            SchemaFieldType.DateTime => node is JsonValue vt && (vt.TryGetValue<DateTime>(out _) || vt.TryGetValue<DateTimeOffset>(out _)),
            SchemaFieldType.Guid => node is JsonValue vg && vg.TryGetValue<Guid>(out _),
            SchemaFieldType.Object => node is JsonObject,
            _ => true
        };
    }

    private static string NormalizeTypeName(string typeName)
    {
        if (string.IsNullOrWhiteSpace(typeName))
            return typeName;

        // AssemblyQualifiedName -> FullName
        var noAssembly = typeName.Split(',')[0].Trim();
        return noAssembly.Replace('+', '+'); // оставляем вложенные типы в CLR-формате
    }
}