using SyncFlow.Core.Abstractions;
using SyncFlow.Core.ConflictResolution;
using SyncFlow.Core.Models;
using Xunit;

namespace SyncFlow.Core.Tests;

public sealed class LWWConflictResolverTests
{
    private static SyncEntity CreateEntity(
        long version,
        DateTime updatedAt,
        string title,
        string content = "content",
        bool isDeleted = false)
        => new()
        {
            Id = Guid.Parse("11111111-1111-1111-1111-111111111111"),
            TypeName = "Note",
            SchemaVersion = 1,
            PayloadUtf8 = TestPayloads.Utf8(new { Title = title, Content = content }),
            UpdatedAt = updatedAt,
            IsDeleted = isDeleted,
            Version = version
        };

    [Fact]
    public void Resolve_WhenLocalIsNull_ReturnsIncoming()
    {
        var resolver = new LWWConflictResolver<SyncEntity>();
        var incoming = CreateEntity(1, DateTime.UtcNow, "incoming");

        var (result, action) = resolver.Resolve(null, incoming);

        Assert.Same(incoming, result);
        Assert.Equal(ConflictResolutionAction.AcceptIncoming, action);
    }

    [Fact]
    public void Resolve_WhenIncomingVersionIsHigher_ReturnsIncoming()
    {
        var resolver = new LWWConflictResolver<SyncEntity>();
        var local = CreateEntity(1, DateTime.UtcNow.AddMinutes(-10), "local");
        var incoming = CreateEntity(2, DateTime.UtcNow.AddMinutes(-20), "incoming");

        var (result, action) = resolver.Resolve(local, incoming);

        Assert.Same(incoming, result);
        Assert.Equal(ConflictResolutionAction.AcceptIncoming, action);
    }

    [Fact]
    public void Resolve_WhenLocalVersionIsHigher_ReturnsLocal()
    {
        var resolver = new LWWConflictResolver<SyncEntity>();
        var local = CreateEntity(3, DateTime.UtcNow, "local");
        var incoming = CreateEntity(2, DateTime.UtcNow.AddMinutes(10), "incoming");

        var (result, action) = resolver.Resolve(local, incoming);

        Assert.Same(local, result);
        Assert.Equal(ConflictResolutionAction.AcceptLocal, action);
    }

    [Fact]
    public void Resolve_WhenVersionsAreEqual_NewerUpdatedAtWins()
    {
        var resolver = new LWWConflictResolver<SyncEntity>();
        var local = CreateEntity(2, DateTime.UtcNow.AddMinutes(-10), "local");
        var incoming = CreateEntity(2, DateTime.UtcNow, "incoming");

        var (result, action) = resolver.Resolve(local, incoming);

        Assert.Same(incoming, result);
        Assert.Equal(ConflictResolutionAction.AcceptIncoming, action);
    }

    [Fact]
    public void Resolve_WhenVersionsAndTimestampsAreEqual_ReturnsIncoming()
    {
        var resolver = new LWWConflictResolver<SyncEntity>();
        var ts = DateTime.UtcNow;
        var local = CreateEntity(2, ts, "local");
        var incoming = CreateEntity(2, ts, "incoming");

        var (result, action) = resolver.Resolve(local, incoming);

        Assert.Same(incoming, result);
        Assert.Equal(ConflictResolutionAction.AcceptIncoming, action);
    }

    [Fact]
    public void Resolve_WhenIncomingIsDeleted_AndNewerVersion_Wins()
    {
        var resolver = new LWWConflictResolver<SyncEntity>();
        var local = CreateEntity(1, DateTime.UtcNow.AddMinutes(-5), "local");
        var incoming = CreateEntity(2, DateTime.UtcNow, "incoming", isDeleted: true);

        var (result, action) = resolver.Resolve(local, incoming);

        Assert.Same(incoming, result);
        Assert.True(result!.IsDeleted);
        Assert.Equal(ConflictResolutionAction.AcceptIncoming, action);
    }
}