using System.Text.Json;
using SyncFlow.Core.Models;
using SyncFlow.Core.Providers;
using Xunit;

namespace SyncFlow.Core.Tests;

public sealed class FileStoresTests
{
    [Fact]
    public async Task FileChangeLogStore_ShouldPersistBatchesAndCursors()
    {
        var dir = CreateTempDir();
        var changesFile = Path.Combine(dir, "changes.ndjson");
        File.WriteAllText(changesFile, "[]");

        var batch = new ChangeBatch
        {
            Id = Guid.NewGuid(),
            Timestamp = DateTime.UtcNow,
            Changes =
            [
                new SyncEntity
                {
                    Id = Guid.NewGuid(),
                    TypeName = "Note",
                    SchemaVersion = 1,
                    PayloadUtf8 = TestPayloads.Utf8("""{"Title":"A"}"""),
                    UpdatedAt = DateTime.UtcNow,
                    Version = 1
                }
            ]
        };

        await using (var store = new FileChangeLogStore(changesFile))
        {
            await store.SaveBatchAsync(batch);

            await WaitUntilAsync(async () => await store.HasAppliedAsync(batch.Id));

            var fromSince = await store.GetChangesSinceAsync("peer-x", DateTime.UtcNow.AddHours(-1));
            Assert.Single(fromSince);

            var cursor = new SyncCursor
            {
                LastSyncTime = DateTime.UtcNow,
                LastOperationId = batch.Changes[0].Id
            };

            await store.SetCursorAsync("peer-x", cursor);

            var loadedCursor = await store.GetCursorAsync("peer-x");
            Assert.NotNull(loadedCursor);
            Assert.Equal(cursor.LastSyncTime, loadedCursor!.LastSyncTime);
            Assert.Equal(cursor.LastOperationId, loadedCursor.LastOperationId);
        }

        await using (var reopened = new FileChangeLogStore(changesFile))
        {
            var loadedCursor = await reopened.GetCursorAsync("peer-x");
            Assert.NotNull(loadedCursor);
            Assert.Equal(batch.Changes[0].Id, loadedCursor!.LastOperationId);
        }

        CleanupTempDir(dir);
    }

    [Fact]
    public async Task FileChangeLogStore_ShouldTrackDeliveredPerPeer()
    {
        var dir = CreateTempDir();
        var changesFile = Path.Combine(dir, "changes.ndjson");
        File.WriteAllText(changesFile, "[]");

        var batch = new ChangeBatch
        {
            Id = Guid.NewGuid(),
            Timestamp = DateTime.UtcNow,
            Changes =
            [
                new SyncEntity
                {
                    Id = Guid.NewGuid(),
                    TypeName = "Note",
                    SchemaVersion = 1,
                    PayloadUtf8 = TestPayloads.Utf8("""{"Title":"A"}"""),
                    UpdatedAt = DateTime.UtcNow,
                    Version = 1
                }
            ]
        };

        await using (var store = new FileChangeLogStore(changesFile))
        {
            await store.SaveBatchAsync(batch);
            await WaitUntilAsync(async () => await store.HasAppliedAsync(batch.Id));

            var peer1 = "peer-1";
            var peer2 = "peer-2";

            var before1 = await store.GetChangesSinceAsync(peer1, DateTime.UtcNow.AddHours(-1));
            var before2 = await store.GetChangesSinceAsync(peer2, DateTime.UtcNow.AddHours(-1));

            Assert.Single(before1);
            Assert.Single(before2);

            await store.MarkDeliveredAsync(peer1, batch.Id);

            var after1 = await store.GetChangesSinceAsync(peer1, DateTime.UtcNow.AddHours(-1));
            var after2 = await store.GetChangesSinceAsync(peer2, DateTime.UtcNow.AddHours(-1));

            Assert.Empty(after1);
            Assert.Single(after2);
        }

        CleanupTempDir(dir);
    }

    [Fact]
    public async Task FileChangeLogStore_ShouldFindDeletedState_AndRebuildEntityState()
    {
        var dir = CreateTempDir();
        var changesFile = Path.Combine(dir, "changes.ndjson");
        File.WriteAllText(changesFile, "[]");

        var id = Guid.NewGuid();
        var createdAt = DateTime.UtcNow.AddMinutes(-10);
        var deletedAt = DateTime.UtcNow.AddMinutes(-5);

        var addBatch = new ChangeBatch
        {
            Id = Guid.NewGuid(),
            Timestamp = createdAt,
            Changes =
            [
                new SyncEntity
                {
                    Id = id,
                    TypeName = "Note",
                    SchemaVersion = 1,
                    PayloadUtf8 = TestPayloads.Utf8("""{"Title":"Alive"}"""),
                    UpdatedAt = createdAt,
                    IsDeleted = false,
                    Version = 1
                }
            ]
        };

        var deleteBatch = new ChangeBatch
        {
            Id = Guid.NewGuid(),
            Timestamp = deletedAt,
            Changes =
            [
                new SyncEntity
                {
                    Id = id,
                    TypeName = "Note",
                    SchemaVersion = 1,
                    PayloadUtf8 = Array.Empty<byte>(),
                    UpdatedAt = deletedAt,
                    IsDeleted = true,
                    Version = 2
                }
            ]
        };

        await using var store = new FileChangeLogStore(changesFile);

        await store.SaveBatchAsync(addBatch);
        await store.SaveBatchAsync(deleteBatch);

        await WaitUntilAsync(async () =>
            await store.HasAppliedAsync(addBatch.Id) &&
            await store.HasAppliedAsync(deleteBatch.Id));

        var deleted = await store.GetLastDeletedStateAsync(id);
        Assert.NotNull(deleted);
        Assert.True(deleted!.IsDeleted);
        Assert.Equal(deletedAt, deleted.UpdatedAt);

        var rebuilt = await store.RebuildEntityStateAsync(id, deletedAt.AddSeconds(1));
        Assert.NotNull(rebuilt);
        Assert.Equal(id, rebuilt!.Id);
        Assert.True(rebuilt.IsDeleted);
    }

    [Fact]
    public async Task FileChangeLogStore_ShouldCleanupOldBatches()
    {
        var dir = CreateTempDir();
        var changesFile = Path.Combine(dir, "changes.ndjson");
        File.WriteAllText(changesFile, "[]");

        var oldBatch = new ChangeBatch
        {
            Id = Guid.NewGuid(),
            Timestamp = DateTime.UtcNow.AddDays(-10),
            Changes =
            [
                new SyncEntity
                {
                    Id = Guid.NewGuid(),
                    TypeName = "Note",
                    SchemaVersion = 1,
                    PayloadUtf8 = TestPayloads.Utf8("""{"Title":"Old"}"""),
                    UpdatedAt = DateTime.UtcNow.AddDays(-10),
                    Version = 1
                }
            ]
        };

        await using var store = new FileChangeLogStore(changesFile);

        await store.SaveBatchAsync(oldBatch);
        await WaitUntilAsync(async () => await store.HasAppliedAsync(oldBatch.Id));

        var removed = await store.CleanupOlderThanAsync(DateTime.UtcNow.AddDays(-1));
        Assert.Equal(1, removed);

        var afterCleanup = await store.GetChangesSinceAsync("peer-x", DateTime.UtcNow.AddDays(-30));
        Assert.Empty(afterCleanup);

        CleanupTempDir(dir);
    }

    [Fact]
    public async Task FilePendingConflictStore_ShouldPersistAddUpdateAndRemove()
    {
        var dir = CreateTempDir();
        var file = Path.Combine(dir, "pending_conflicts.json");
        File.WriteAllText(file, "[]");

        var record = new ConflictRecord
        {
            EntityId = Guid.NewGuid(),
            TypeName = "Note",
            Local = new SyncEntity
            {
                Id = Guid.NewGuid(),
                TypeName = "Note",
                SchemaVersion = 1,
                PayloadUtf8 = TestPayloads.Utf8("""{"Title":"Local"}"""),
                UpdatedAt = DateTime.UtcNow,
                Version = 1
            },
            Incoming = new SyncEntity
            {
                Id = Guid.NewGuid(),
                TypeName = "Note",
                SchemaVersion = 1,
                PayloadUtf8 = TestPayloads.Utf8("""{"Title":"Remote"}"""),
                UpdatedAt = DateTime.UtcNow,
                Version = 2
            }
        };

        await using (var store = new FilePendingConflictStore(file))
        {
            await store.AddAsync(record);

            var loaded = await store.GetByIdAsync(record.Id);
            Assert.NotNull(loaded);
            Assert.Equal(record.EntityId, loaded!.EntityId);
            Assert.Equal(1, await store.CountAsync());

            var updated = record with
            {
                IsResolved = true,
                ResolvedAt = DateTime.UtcNow,
                ResolvedBy = "tester",
                ResolutionNote = "accepted incoming"
            };

            await store.UpdateAsync(updated);

            var loadedUpdated = await store.GetByIdAsync(record.Id);
            Assert.NotNull(loadedUpdated);
            Assert.True(loadedUpdated!.IsResolved);
        }

        await using (var reopened = new FilePendingConflictStore(file))
        {
            var loaded = await reopened.GetByIdAsync(record.Id);
            Assert.NotNull(loaded);
            Assert.True(loaded!.IsResolved);

            await reopened.RemoveAsync(record.Id);
            Assert.Equal(0, await reopened.CountAsync());
        }

        CleanupTempDir(dir);
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> predicate, int timeoutMs = 5000)
    {
        var started = Environment.TickCount64;

        while (Environment.TickCount64 - started < timeoutMs)
        {
            if (await predicate())
                return;

            await Task.Delay(100);
        }

        throw new TimeoutException("Condition was not met in time.");
    }

    private static string CreateTempDir()
    {
        var dir = Path.Combine(Path.GetTempPath(), "syncflow-tests", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        return dir;
    }

    private static void CleanupTempDir(string dir)
    {
        try
        {
            if (Directory.Exists(dir))
                Directory.Delete(dir, true);
        }
        catch
        {
        }
    }
}