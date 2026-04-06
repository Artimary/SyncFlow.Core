using System.Text.Json;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Classes;
using SyncFlow.Core.Sync;
using Xunit;

namespace SyncFlow.Core.Tests;

public class ServerlessSyncFunctionPrototypeTests
{
    [Fact]
    public void HandleJson_ValidRequest_ReturnsAppliedCount()
    {
        // Arrange
        var sut = new ServerlessSyncFunctionPrototype(new SchemaRegistry());
        var request = new ServerlessSyncFunctionPrototype.ServerlessSyncFunctionRequest(
            IncomingDelta: new List<SyncEntity>
            {
                new SyncEntity { Id = Guid.NewGuid() }
            });

        var json = JsonSerializer.Serialize(request);

        // Act
        var responseJson = sut.HandleJson(json);
        var response = JsonSerializer.Deserialize<ServerlessSyncFunctionPrototype.ServerlessSyncFunctionResponse>(responseJson);

        // Assert
        Assert.NotNull(response);
        Assert.Equal(1, response!.AppliedCount);
        Assert.NotNull(response.PendingConflicts);
    }

    [Fact]
    public void HandleJson_EmptyDelta_ReturnsZeroApplied()
    {
        // Arrange
        var sut = new ServerlessSyncFunctionPrototype(new SchemaRegistry());
        var request = new ServerlessSyncFunctionPrototype.ServerlessSyncFunctionRequest(
            IncomingDelta: Array.Empty<SyncEntity>());

        var json = JsonSerializer.Serialize(request);

        // Act
        var responseJson = sut.HandleJson(json);
        var response = JsonSerializer.Deserialize<ServerlessSyncFunctionPrototype.ServerlessSyncFunctionResponse>(responseJson);

        // Assert
        Assert.NotNull(response);
        Assert.Equal(0, response!.AppliedCount);
        Assert.NotNull(response.PendingConflicts);
    }

    [Fact]
    public void HandleJson_NullPayload_ThrowsInvalidOperationException()
    {
        // Arrange
        var sut = new ServerlessSyncFunctionPrototype(new SchemaRegistry());

        // Act + Assert
        Assert.Throws<InvalidOperationException>(() => sut.HandleJson("null"));
    }

    [Fact]
    public void HandleJson_MalformedJson_ThrowsJsonException()
    {
        // Arrange
        var sut = new ServerlessSyncFunctionPrototype(new SchemaRegistry());

        // Act + Assert
        Assert.Throws<JsonException>(() => sut.HandleJson("{ this is not valid json }"));
    }

    [Fact]
    public void HandleJson_WithoutMode_UsesDefaultAndSucceeds()
    {
        // Arrange
        var sut = new ServerlessSyncFunctionPrototype(new SchemaRegistry());

        // mode intentionally omitted (default should be used)
        var json = """
        {
          "IncomingDelta": [
            { "Id": "00000000-0000-0000-0000-000000000001" }
          ]
        }
        """;

        // Act
        var responseJson = sut.HandleJson(json);
        var response = JsonSerializer.Deserialize<ServerlessSyncFunctionPrototype.ServerlessSyncFunctionResponse>(responseJson);

        // Assert
        Assert.NotNull(response);
        Assert.Equal(1, response!.AppliedCount);
    }
}