using System.Text;
using SyncFlow.Core.Models;
using SyncFlow.Core.Sync;
using Xunit;

namespace SyncFlow.Core.Tests;

public class EventReplayServiceTests
{
    [Fact]
    public void Rebuild_ShouldReturnNull_WhenNoEventsForEntity()
    {
        var svc = new EventReplayService();
        var result = svc.Rebuild(Guid.NewGuid(), []);
        Assert.Null(result);
    }

    [Fact]
    public void Rebuild_ShouldReturnLastState_RespectingAsOf()
    {
        var id = Guid.NewGuid();
        var t1 = DateTime.UtcNow.AddMinutes(-10);
        var t2 = DateTime.UtcNow.AddMinutes(-5);

        var events = new List<SyncEvent>
        {
            new() { EntityId = id, TypeName = "Note", SchemaVersion = 1, Payload = """{"Title":"v1"}""", Operation = ChangeOperation.Update, OccurredAtUtc = t1 },
            new() { EntityId = id, TypeName = "Note", SchemaVersion = 1, Payload = """{"Title":"v2"}""", Operation = ChangeOperation.Delete, OccurredAtUtc = t2 }
        };

        var svc = new EventReplayService();

        var asOfT1 = svc.Rebuild(id, events, t1);
        Assert.NotNull(asOfT1);
        Assert.False(asOfT1!.IsDeleted);
        Assert.Contains("v1", Encoding.UTF8.GetString(asOfT1!.PayloadUtf8));

        var latest = svc.Rebuild(id, events);
        Assert.NotNull(latest);
        Assert.True(latest!.IsDeleted);
    }
}