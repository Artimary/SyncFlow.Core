using SyncFlow.Core.Models;
using SyncFlow.Core.Providers;
using Xunit;

namespace SyncFlow.Core.Tests;

public class FileStoresTests
{
    [Fact]
    public async Task FileChangeLogStore_ShouldPersistBatchesAndCursors()
    {
        var dir = Path.Combine(Path.GetTempPath(), "syncflow-tests", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        var file = Path.Combine(dir, "changes.json");

        try
        {
            var store = new FileChangeLogStore(file);
            var batch = new ChangeBatch
            {
                Id = Guid.NewGuid(),
                Timestamp = DateTime.UtcNow,
                Changes = [new SyncEntity { Id = Guid.NewGuid(), Payload = "{}" }]
            };

            await store.SaveBatchAsync(batch);
            var hasApplied = await store.HasAppliedAsync(batch.Id);
            var fromSince = await store.GetChangesSinceAsync("peer-x", DateTime.UtcNow.AddHours(-1));

            await store.SetCursorAsync("peer-x", new SyncCursor { LastSyncTime = DateTime.UtcNow });
            var cursor = await store.GetCursorAsync("peer-x");

            Assert.True(hasApplied);
            Assert.Single(fromSince);
            Assert.NotNull(cursor);
        }
        finally
        {
            if (Directory.Exists(dir)) Directory.Delete(dir, true);
        }
    }

    [Fact]
    public async Task FileEventStore_ShouldAppendAndReadEntityStream()
    {
        var dir = Path.Combine(Path.GetTempPath(), "syncflow-tests", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        var file = Path.Combine(dir, "events.ndjson");

        try
        {
            var store = new FileEventStore(file);
            var id = Guid.NewGuid();

            await store.AppendAsync(new SyncEvent
            {
                EventId = Guid.NewGuid(),
                EntityId = id,
                TypeName = "Note",
                Operation = ChangeOperation.Update,
                Payload = """{"Title":"v1"}""",
                OccurredAtUtc = DateTime.UtcNow.AddMinutes(-2)
            });

            await store.AppendAsync(new SyncEvent
            {
                EventId = Guid.NewGuid(),
                EntityId = id,
                TypeName = "Note",
                Operation = ChangeOperation.Update,
                Payload = """{"Title":"v2"}""",
                OccurredAtUtc = DateTime.UtcNow.AddMinutes(-1)
            });

            var stream = await store.ReadEntityStreamAsync(id);
            Assert.Equal(2, stream.Count);
            Assert.True(stream[0].OccurredAtUtc <= stream[1].OccurredAtUtc);
        }
        finally
        {
            if (Directory.Exists(dir)) Directory.Delete(dir, true);
        }
    }
}