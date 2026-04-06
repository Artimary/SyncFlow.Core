using SyncFlow.Core.Abstractions;
using SyncFlow.Core.ChangeTracking;
using SyncFlow.Core.Models;
using Xunit;

namespace SyncFlow.Core.Tests;

public class ChangeTrackerTests
{
    [Fact]
    public async Task TrackChangeAsync_Delete_SetsIsDeletedTrue_AndSavesBatch()
    {
        // Arrange
        var store = new FakeChangeLogStore();
        var sut = new ChangeTracker(store);

        var original = new SyncEntity
        {
            Id = Guid.NewGuid(),
            IsDeleted = false,
            UpdatedAt = DateTime.UtcNow.AddHours(-1)
        };

        var before = DateTime.UtcNow;

        // Act
        await sut.TrackChangeAsync(original, ChangeOperation.Delete);

        var after = DateTime.UtcNow;

        // Assert
        Assert.Equal(1, store.SaveCalls);
        Assert.NotNull(store.LastBatch);
        Assert.NotEqual(Guid.Empty, store.LastBatch!.Id);
        Assert.InRange(store.LastBatch.Timestamp, before, after);

        var savedEntity = Assert.Single(store.LastBatch.Changes);
        Assert.Equal(original.Id, savedEntity.Id);
        Assert.True(savedEntity.IsDeleted);
        Assert.InRange(savedEntity.UpdatedAt, before, after);

        // исходная сущность не должна мутировать
        Assert.False(original.IsDeleted);
    }

    [Theory]
    [InlineData(ChangeOperation.Add)]
    [InlineData(ChangeOperation.Update)]
    public async Task TrackChangeAsync_CreateOrUpdate_SetsIsDeletedFalse(ChangeOperation operation)
    {
        // Arrange
        var store = new FakeChangeLogStore();
        var sut = new ChangeTracker(store);

        var original = new SyncEntity
        {
            Id = Guid.NewGuid(),
            IsDeleted = true, // проверяем, что флаг корректно переопределяется
            UpdatedAt = DateTime.UtcNow.AddDays(-1)
        };

        // Act
        await sut.TrackChangeAsync(original, operation);

        // Assert
        var savedEntity = Assert.Single(store.LastBatch!.Changes);
        Assert.Equal(original.Id, savedEntity.Id);
        Assert.False(savedEntity.IsDeleted);
    }

    [Fact]
    public async Task TrackChangeAsync_AlwaysCreatesSingleEntityBatch()
    {
        // Arrange
        var store = new FakeChangeLogStore();
        var sut = new ChangeTracker(store);

        var entity = new SyncEntity
        {
            Id = Guid.NewGuid(),
            UpdatedAt = DateTime.UtcNow
        };

        // Act
        await sut.TrackChangeAsync(entity, ChangeOperation.Update);

        // Assert
        Assert.NotNull(store.LastBatch);
        Assert.Single(store.LastBatch!.Changes);
    }

    private sealed class FakeChangeLogStore : IChangeLogStore
    {
        public int SaveCalls { get; private set; }
        public ChangeBatch? LastBatch { get; private set; }

        public Task SaveBatchAsync(ChangeBatch batch, CancellationToken ct = default)
        {
            SaveCalls++;
            LastBatch = batch;
            return Task.CompletedTask;
        }

        public Task<IEnumerable<ChangeBatch>> GetChangesSinceAsync(string remoteAgentId, DateTime since, CancellationToken ct = default)
            => Task.FromResult(Enumerable.Empty<ChangeBatch>());

        public Task<SyncCursor?> GetCursorAsync(string remoteAgentId, CancellationToken ct = default)
            => Task.FromResult<SyncCursor?>(null);

        public Task SetCursorAsync(string remoteAgentId, SyncCursor cursor, CancellationToken ct = default)
            => Task.CompletedTask;

        public Task<bool> HasAppliedAsync(Guid batchId, CancellationToken ct = default)
            => Task.FromResult(false);

        public Task MarkDeliveredAsync(Guid batchId, CancellationToken ct = default)
            => Task.CompletedTask;
    }
}