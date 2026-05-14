using System.Text.Json.Nodes;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Classes;
using Xunit;

namespace SyncFlow.Core.Tests;

public class DynamicEntityMapperTests
{
    private readonly DynamicEntityMapper _mapper = new();

    private sealed class NoteDto
    {
        public string Title { get; set; } = string.Empty;
        public int Priority { get; set; }
    }

    [Fact]
    public void ToSyncEntity_FromPoco_SetsAllRequiredFields()
    {
        // Arrange
        var model = new NoteDto { Title = "Test", Priority = 3 };
        var id = Guid.NewGuid();
        var ts = new DateTime(2026, 04, 03, 10, 00, 00, DateTimeKind.Utc);

        // Act
        var entity = _mapper.ToSyncEntity(
            typeName: "Note",
            schemaVersion: 2,
            model: model,
            id: id,
            updatedAtUtc: ts);

        // Assert
        Assert.Equal(id, entity.Id);
        Assert.Equal("Note", entity.TypeName);
        Assert.Equal(2, entity.SchemaVersion);
        Assert.Equal(ts, entity.UpdatedAt);

        var json = JsonNode.Parse(entity.PayloadUtf8) as JsonObject;
        Assert.NotNull(json);
        Assert.Equal("Test", json!["Title"]?.GetValue<string>());
        Assert.Equal(3, json["Priority"]?.GetValue<int>());
    }

    [Fact]
    public void ToSyncEntity_FromJsonObject_PreservesPayload()
    {
        // Arrange
        var payload = new JsonObject
        {
            ["name"] = "Alice",
            ["age"] = 25
        };

        // Act
        var entity = _mapper.ToSyncEntity("User", 1, payload);

        // Assert
        var json = JsonNode.Parse(entity.PayloadUtf8) as JsonObject;
        Assert.NotNull(json);
        Assert.Equal("Alice", json!["name"]?.GetValue<string>());
        Assert.Equal(25, json["age"]?.GetValue<int>());
    }

    [Fact]
    public void ToSyncEntity_WithoutIdAndUpdatedAt_GeneratesValues()
    {
        // Arrange
        var before = DateTime.UtcNow;

        // Act
        var entity = _mapper.ToSyncEntity("Any", 1, new { X = 1 });

        // Assert
        var after = DateTime.UtcNow;
        Assert.NotEqual(Guid.Empty, entity.Id);
        Assert.InRange(entity.UpdatedAt, before.AddSeconds(-1), after.AddSeconds(1));
    }

    [Fact]
    public void ToJsonObject_WhenPayloadIsObject_ReturnsObject()
    {
        // Arrange
        var entity = new SyncEntity
        {
            Id = Guid.NewGuid(),
            TypeName = "Note",
            SchemaVersion = 1,
            PayloadUtf8 = TestPayloads.Utf8("""{"title":"Hello","done":false}"""),
            UpdatedAt = DateTime.UtcNow
        };

        // Act
        var json = _mapper.ToJsonObject(entity);

        // Assert
        Assert.Equal("Hello", json["title"]?.GetValue<string>());
        Assert.False(json["done"]!.GetValue<bool>());
    }

    [Fact]
    public void ToJsonObject_WhenPayloadIsNotObject_ReturnsEmptyObject()
    {
        // Arrange
        var entity = new SyncEntity
        {
            Id = Guid.NewGuid(),
            TypeName = "Arr",
            SchemaVersion = 1,
            PayloadUtf8 = TestPayloads.Utf8("""[1,2,3]"""),
            UpdatedAt = DateTime.UtcNow
        };

        // Act
        var json = _mapper.ToJsonObject(entity);

        // Assert
        Assert.Empty(json);
    }

    [Fact]
    public void ToJsonObject_WhenPayloadIsInvalid_ThrowsJsonException()
    {
        // Arrange
        var entity = new SyncEntity
        {
            Id = Guid.NewGuid(),
            TypeName = "Broken",
            SchemaVersion = 1,
            PayloadUtf8 = TestPayloads.Utf8("""{invalid-json}"""),
            UpdatedAt = DateTime.UtcNow
        };

        // Act + Assert
        Assert.ThrowsAny<System.Text.Json.JsonException>(() => _mapper.ToJsonObject(entity));
    }

    [Fact]
    public void ToModel_DeserializesToRequestedType()
    {
        // Arrange
        var entity = new SyncEntity
        {
            Id = Guid.NewGuid(),
            TypeName = "Note",
            SchemaVersion = 1,
            PayloadUtf8 = TestPayloads.Utf8("""{"Title":"Mapped","Priority":7}"""),
            UpdatedAt = DateTime.UtcNow
        };

        // Act
        var model = _mapper.ToModel<NoteDto>(entity);

        // Assert
        Assert.NotNull(model);
        Assert.Equal("Mapped", model.Title);
        Assert.Equal(7, model.Priority);
    }
}