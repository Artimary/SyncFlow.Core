using SyncFlow.Core.ConflictResolution;
using SyncFlow.Core.Models;
using Xunit;

namespace SyncFlow.Core.Tests;

public sealed class LWWConflictResolverTests
{
    private static SyncEntity CreateEntity(DateTime updatedAt, string payload = "{}")
        => new()
        {
            Id = Guid.Parse("11111111-1111-1111-1111-111111111111"),
            TypeName = "Note",
            SchemaVersion = 1,
            Payload = payload,
            UpdatedAt = updatedAt,
            IsDeleted = false
        };

    [Fact]
    public void Resolve_WhenLocalIsNull_ReturnsIncoming()
    {
        var resolver = new LWWConflictResolver<SyncEntity>();
        var incoming = CreateEntity(DateTime.UtcNow);

        var resolved = resolver.Resolve(null, incoming);

        Assert.Same(incoming, resolved);
    }

    [Fact]
    public void Resolve_WhenIncomingIsNewer_ReturnsIncoming()
    {
        var resolver = new LWWConflictResolver<SyncEntity>();
        var local = CreateEntity(DateTime.UtcNow.AddMinutes(-10), """{"Title":"local"}""");
        var incoming = CreateEntity(DateTime.UtcNow, """{"Title":"incoming"}""");

        var resolved = resolver.Resolve(local, incoming);

        Assert.Same(incoming, resolved);
    }

    [Fact]
    public void Resolve_WhenIncomingIsOlder_ReturnsLocal()
    {
        var resolver = new LWWConflictResolver<SyncEntity>();
        var local = CreateEntity(DateTime.UtcNow, """{"Title":"local"}""");
        var incoming = CreateEntity(DateTime.UtcNow.AddMinutes(-10), """{"Title":"incoming"}""");

        var resolved = resolver.Resolve(local, incoming);

        Assert.Same(local, resolved);
    }

    [Fact]
    public void Resolve_WhenTimestampsAreEqual_ReturnsIncoming()
    {
        var resolver = new LWWConflictResolver<SyncEntity>();
        var ts = DateTime.UtcNow;
        var local = CreateEntity(ts, """{"Title":"local"}""");
        var incoming = CreateEntity(ts, """{"Title":"incoming"}""");

        var resolved = resolver.Resolve(local, incoming);

        Assert.Same(incoming, resolved);
    }
}