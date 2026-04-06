using SyncFlow.Core.Models;
using Xunit;

namespace SyncFlow.Core.Tests;

public class SyncEventTests
{
    private static SyncEvent CreateBaseEvent() => new()
    {
        EventId = Guid.Parse("11111111-1111-1111-1111-111111111111"),
        EntityId = Guid.Parse("22222222-2222-2222-2222-222222222222"),
        TypeName = "Note",
        Operation = Enum.GetValues<ChangeOperation>()[0],
        SchemaVersion = 1,
        Payload = """{"title":"hello","content":"world"}""",
        AgentId = "agent-1",
        OccurredAtUtc = new DateTime(2026, 04, 03, 10, 30, 00, DateTimeKind.Utc),
        PrevHash = "ABCDEF",
        Hash = "IGNORED_FIELD"
    };

    [Fact]
    public void ComputeHash_SameEvent_ReturnsSameHash()
    {
        var e = CreateBaseEvent();

        var h1 = SyncEvent.ComputeHash(e);
        var h2 = SyncEvent.ComputeHash(e);

        Assert.Equal(h1, h2);
    }

    [Fact]
    public void ComputeHash_ChangingIncludedField_ChangesHash()
    {
        var e1 = CreateBaseEvent();
        var e2 = e1 with { Payload = """{"title":"changed","content":"world"}""" };

        var h1 = SyncEvent.ComputeHash(e1);
        var h2 = SyncEvent.ComputeHash(e2);

        Assert.NotEqual(h1, h2);
    }

    [Fact]
    public void ComputeHash_DoesNotDependOnHashProperty()
    {
        var e1 = CreateBaseEvent() with { Hash = "HASH_1" };
        var e2 = e1 with { Hash = "HASH_2" };

        var h1 = SyncEvent.ComputeHash(e1);
        var h2 = SyncEvent.ComputeHash(e2);

        Assert.Equal(h1, h2);
    }

    [Fact]
    public void ComputeHash_ReturnsUpperHexSha256()
    {
        var e = CreateBaseEvent();

        var hash = SyncEvent.ComputeHash(e);

        Assert.Equal(64, hash.Length); // SHA-256 = 32 bytes = 64 hex chars
        Assert.Matches("^[0-9A-F]{64}$", hash);
    }
}