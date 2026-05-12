#nullable enable
using System.Text.Json.Nodes;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Classes;
using Xunit;

namespace SyncFlow.Core.Tests;

public class SchemaRegistryTests
{
    private sealed class Address
    {
        public string City { get; set; } = string.Empty;
    }

    private sealed class TestModelV1
    {
        public string Name { get; set; } = string.Empty;       // required
        public string? Description { get; set; }               // nullable
        public int Age { get; set; }                           // Int64
        public List<int> Scores { get; set; } = new();         // array Int64
        public Address Home { get; set; } = new();             // object
        public Guid ExternalId { get; set; }                   // Guid
    }

    [Fact]
    public void Register_Generic_And_GetLatest_ShouldReturnSchema()
    {
        var registry = new SchemaRegistry();

        var schema = registry.Register<TestModelV1>(version: 1);

        Assert.NotNull(schema);
        Assert.Equal(typeof(TestModelV1).FullName, schema.TypeName);
        Assert.Equal(1, schema.Version);

        var latest = registry.Get(typeof(TestModelV1).FullName!);
        Assert.NotNull(latest);
        Assert.Equal(1, latest!.Version);
    }

    [Fact]
    public void Register_MultipleVersions_GetLatestVersion_ShouldReturnMax()
    {
        var registry = new SchemaRegistry();

        registry.Register<TestModelV1>(version: 1, typeName: "Note");
        registry.Register<TestModelV1>(version: 2, typeName: "Note");

        Assert.Equal(2, registry.GetLatestVersion("Note"));

        var v1 = registry.Get("Note", 1);
        var v2 = registry.Get("Note", 2);

        Assert.NotNull(v1);
        Assert.NotNull(v2);
        Assert.Equal(1, v1!.Version);
        Assert.Equal(2, v2!.Version);
    }

    [Fact]
    public void Get_ForUnknownSchema_ShouldReturnNull()
    {
        var registry = new SchemaRegistry();

        Assert.Null(registry.Get("Unknown"));
        Assert.Null(registry.GetLatestVersion("Unknown"));
    }

    [Fact]
    public void Register_ShouldMapFieldTypesCorrectly()
    {
        var registry = new SchemaRegistry();
        var schema = registry.Register<TestModelV1>(version: 1);

        Assert.Equal(SchemaFieldType.String, schema.Fields["Name"].Type);
        Assert.Equal(SchemaFieldType.String, schema.Fields["Description"].Type);
        Assert.Equal(SchemaFieldType.Int64, schema.Fields["Age"].Type);
        Assert.Equal(SchemaFieldType.Int64, schema.Fields["Scores"].Type);
        Assert.True(schema.Fields["Scores"].IsArray);
        Assert.Equal(SchemaFieldType.Object, schema.Fields["Home"].Type);
        Assert.Equal(nameof(Address), schema.Fields["Home"].ReferencedTypeName);
        Assert.Equal(SchemaFieldType.Guid, schema.Fields["ExternalId"].Type);
    }

    [Fact]
    public void TryValidate_ForUnknownSchema_ShouldReturnFalseWithMessage()
    {
        var registry = new SchemaRegistry();

        var ok = registry.TryValidate("MissingType", 1, new JsonObject(), out var errors);

        Assert.False(ok);
        Assert.Single(errors);
        Assert.Contains("is not registered", errors[0]);
    }

    [Fact]
    public void TryValidate_MissingRequiredField_ShouldFail()
    {
        var registry = new SchemaRegistry();
        registry.Register<TestModelV1>(1, "Note");

        var payload = new JsonObject
        {
            ["Age"] = 10,
            ["Scores"] = new JsonArray(1, 2),
            ["Home"] = new JsonObject { ["City"] = "SPB" },
            ["ExternalId"] = Guid.NewGuid()
            // Name missing
        };

        var ok = registry.TryValidate("Note", 1, payload, out var errors);

        Assert.False(ok);
        Assert.Contains(errors, e => e.Contains("Missing required field: Name"));
    }

    [Fact]
    public void TryValidate_IncompatibleType_ShouldFail()
    {
        var registry = new SchemaRegistry();
        registry.Register<TestModelV1>(1, "Note");

        var payload = new JsonObject
        {
            ["Name"] = "n1",
            ["Age"] = "not-number", // should be Int64
            ["Scores"] = new JsonArray(1, 2),
            ["Home"] = new JsonObject { ["City"] = "SPB" },
            ["ExternalId"] = Guid.NewGuid()
        };

        var ok = registry.TryValidate("Note", 1, payload, out var errors);

        Assert.False(ok);
        Assert.Contains(errors, e => e.Contains("Age") && e.Contains("incompatible type"));
    }

    [Fact]
    public void TryValidate_ValidPayload_ShouldPass()
    {
        var registry = new SchemaRegistry();
        registry.Register<TestModelV1>(1, "Note");

        var payload = new JsonObject
        {
            ["Name"] = "hello",
            ["Description"] = "text",
            ["Age"] = 42,
            ["Scores"] = new JsonArray(10, 20, 30),
            ["Home"] = new JsonObject { ["City"] = "SPB" },
            ["ExternalId"] = Guid.NewGuid()
        };

        var ok = registry.TryValidate("Note", 1, payload, out var errors);

        Assert.True(ok);
        Assert.Empty(errors);
    }

    [Fact]
    public void Register_WithExplicitAssemblyQualifiedTypeName_ShouldBeAccessibleBySameKey()
    {
        var registry = new SchemaRegistry();
        var aqn = typeof(TestModelV1).AssemblyQualifiedName!;
        var canonical = typeof(TestModelV1).FullName!;

        var schema = registry.Register<TestModelV1>(version: 3, typeName: aqn);

        Assert.Equal(canonical, schema.TypeName);

        var fetched = registry.Get(aqn, 3);
        Assert.NotNull(fetched);
        Assert.Equal(canonical, fetched!.TypeName);
        Assert.Equal(3, fetched.Version);
    }
}