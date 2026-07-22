using System.Reflection;
using System.Text.Json;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Classes;
using SyncFlow.Core.SchemaManagement.Interfaces;
using SyncFlow.Core.Sync;
using Xunit;

namespace SyncFlow.Core.Tests;

public sealed class TaskItem
{
    public Guid Id { get; set; }
    public string Title { get; set; } = string.Empty;
    public int Priority { get; set; }
}

public sealed class SyncEngineTests
{
    private static string TaskItemTypeName => typeof(TaskItem).FullName!;

    private sealed class FakeSyncRepository<T> : ISyncCommandRepository<T> where T : class, new()
    {
        private readonly Dictionary<Guid, T> _db = new();

        public Task AddAsync(T entity, CancellationToken ct = default)
        {
            _db[GetId(entity)] = entity;
            return Task.CompletedTask;
        }

        public Task AddRangeAsync(IEnumerable<T> entities, CancellationToken ct = default)
        {
            foreach (var entity in entities)
                _db[GetId(entity)] = entity;

            return Task.CompletedTask;
        }

        public Task UpdateAsync(T entity, CancellationToken ct = default)
        {
            _db[GetId(entity)] = entity;
            return Task.CompletedTask;
        }

        public Task UpdateRangeAsync(IEnumerable<T> entities, CancellationToken ct = default)
        {
            foreach (var entity in entities)
                _db[GetId(entity)] = entity;

            return Task.CompletedTask;
        }

        public Task DeleteAsync(Guid id, CancellationToken ct = default)
        {
            _db.Remove(id);
            return Task.CompletedTask;
        }

        public Task DeleteRangeAsync(IEnumerable<Guid> ids, CancellationToken ct = default)
        {
            foreach (var id in ids)
                _db.Remove(id);

            return Task.CompletedTask;
        }

        public Task ApplyIncomingAsync(SyncEntity incoming, CancellationToken ct = default)
            => ApplyIncomingBatchAsync([incoming], ct);

        public Task ApplyIncomingBatchAsync(IEnumerable<SyncEntity> incoming, CancellationToken ct = default)
            => Task.Run(() =>
            {
                foreach (var entity in incoming)
                {
                    if (entity.IsDeleted)
                    {
                        _db.Remove(entity.Id);
                        continue;
                    }

                    var model = JsonSerializer.Deserialize<T>(entity.PayloadUtf8);
                    if (model is null)
                        throw new InvalidOperationException("Failed to deserialize payload.");

                    SetId(model, entity.Id);
                    _db[entity.Id] = model;
                }
            }, ct);

        public Task<T?> GetByIdAsync(Guid id, CancellationToken ct = default)
            => Task.FromResult(_db.TryGetValue(id, out var entity) ? entity : null);

        public Task<IEnumerable<T>> GetAllAsync(CancellationToken ct = default)
            => Task.FromResult<IEnumerable<T>>(_db.Values.ToArray());

        private static Guid GetId(T entity)
        {
            var prop = typeof(T).GetProperty("Id", BindingFlags.Public | BindingFlags.Instance);
            if (prop is null)
                throw new InvalidOperationException("Entity must have Id property.");

            return (Guid)(prop.GetValue(entity) ?? Guid.Empty);
        }

        private static void SetId(T entity, Guid id)
        {
            var prop = typeof(T).GetProperty("Id", BindingFlags.Public | BindingFlags.Instance);
            prop?.SetValue(entity, id);
        }
    }

    private sealed class FakeChangeLogStore : IChangeLogStore
    {
        public List<ChangeBatch> SavedBatches { get; } = [];
        public HashSet<Guid> AppliedBatches { get; } = [];
        public Dictionary<string, SyncCursor> Cursors { get; } = new(StringComparer.Ordinal);
        public Dictionary<string, HashSet<Guid>> Delivered { get; } = new(StringComparer.Ordinal);

        public Task SaveBatchAsync(ChangeBatch batch, CancellationToken ct = default)
        {
            SavedBatches.Add(batch);
            AppliedBatches.Add(batch.Id);
            return Task.CompletedTask;
        }

        public Task<IEnumerable<ChangeBatch>> GetChangesSinceAsync(string remoteAgentId, DateTime since, CancellationToken ct = default)
            => GetChangesSinceAsync(remoteAgentId, since, int.MaxValue, ct);

        public Task<IEnumerable<ChangeBatch>> GetChangesSinceAsync(string remoteAgentId, DateTime since, int maxChanges, CancellationToken ct = default)
        {
            var delivered = Delivered.TryGetValue(remoteAgentId, out var set) ? set : new HashSet<Guid>();

            var result = new List<ChangeBatch>();
            var count = 0;

            foreach (var batch in SavedBatches.Where(b => b.Timestamp > since).OrderBy(b => b.Timestamp))
            {
                if (delivered.Contains(batch.Id))
                    continue;

                if (count + batch.Changes.Count > maxChanges)
                    break;

                result.Add(batch);
                count += batch.Changes.Count;
            }

            return Task.FromResult<IEnumerable<ChangeBatch>>(result);
        }

        public Task<SyncCursor?> GetCursorAsync(string remoteAgentId, CancellationToken ct = default)
            => Task.FromResult(Cursors.TryGetValue(remoteAgentId, out var cursor) ? cursor : null);

        public Task SetCursorAsync(string remoteAgentId, SyncCursor cursor, CancellationToken ct = default)
        {
            Cursors[remoteAgentId] = cursor;
            return Task.CompletedTask;
        }

        public Task<bool> HasAppliedAsync(Guid batchId, CancellationToken ct = default)
            => Task.FromResult(AppliedBatches.Contains(batchId));

        public Task MarkDeliveredAsync(string remoteAgentId, Guid batchId, CancellationToken ct = default)
        {
            var set = Delivered.TryGetValue(remoteAgentId, out var existing)
                ? existing
                : Delivered[remoteAgentId] = new HashSet<Guid>();

            set.Add(batchId);
            return Task.CompletedTask;
        }

        public Task<SyncEntity?> GetLastDeletedStateAsync(Guid entityId, CancellationToken ct = default)
        {
            foreach (var entity in SavedBatches
                         .OrderByDescending(b => b.Timestamp)
                         .SelectMany(b => b.Changes.OrderByDescending(c => c.UpdatedAt)))
            {
                if (entity.Id == entityId && entity.IsDeleted)
                    return Task.FromResult<SyncEntity?>(entity);
            }

            return Task.FromResult<SyncEntity?>(null);
        }

        public Task<SyncEntity?> RebuildEntityStateAsync(Guid entityId, DateTime asOfUtc, CancellationToken ct = default)
        {
            var latest = SavedBatches
                .Where(b => b.Timestamp <= asOfUtc)
                .OrderBy(b => b.Timestamp)
                .SelectMany(b => b.Changes)
                .Where(c => c.Id == entityId)
                .OrderBy(c => c.UpdatedAt)
                .LastOrDefault();

            return Task.FromResult<SyncEntity?>(latest);
        }

        public Task<int> CleanupOlderThanAsync(DateTime olderThan, CancellationToken ct = default)
        {
            var removed = SavedBatches.RemoveAll(b => b.Timestamp < olderThan);
            return Task.FromResult(removed);
        }
    }

    private sealed class FakeTransport : ISyncTransport
    {
        public List<(Uri Peer, string TypeName, int Version)> SchemaRequests { get; } = [];
        public ChangeBatch? PullBatch { get; set; }
        public ChangeBatch? PushedBatch { get; private set; }
        public SchemaDefinition? SchemaToReturn { get; set; }
        public bool PushResult { get; set; } = true;

        public Task<ChangeBatch?> PullAsync(Uri peerBaseUri, DateTime? since, int? limit = null, CancellationToken ct = default)
            => Task.FromResult(PullBatch);

        public Task<bool> PushAsync(Uri peerBaseUri, ChangeBatch batch, CancellationToken ct = default)
        {
            PushedBatch = batch;
            return Task.FromResult(PushResult);
        }

        public Task<SchemaDefinition?> GetSchemaAsync(Uri peer, string typeName, int version, CancellationToken ct = default)
        {
            SchemaRequests.Add((peer, typeName, version));
            return Task.FromResult(SchemaToReturn);
        }
    }

    [Fact]
    public async Task PullAndApplyAsync_NoRemoteChanges_ReturnsZero()
    {
        var log = new FakeChangeLogStore();
        var transport = new FakeTransport { PullBatch = null };
        var schemaManager = new SchemaRegistry();
        var engine = new SyncEngine(log, transport, "agent-1", CreateProvider(new FakeSyncRepository<TaskItem>()), schemaManager);

        var applied = await engine.PullAndApplyAsync(new Uri("http://peer:8080"));

        Assert.Equal(0, applied);
    }

    [Fact]
    public async Task PullAndApplyAsync_WithRemoteChanges_AppliesAndUpdatesCursor()
    {
        var taskId = Guid.NewGuid();
        var batch = CreateBatch(
            taskId,
            schemaVersion: 1,
            payload: TestPayloads.Utf8(new TaskItem { Id = taskId, Title = "remote", Priority = 1 }));

        var log = new FakeChangeLogStore();
        var transport = new FakeTransport { PullBatch = batch };
        var repo = new FakeSyncRepository<TaskItem>();
        var engine = new SyncEngine(log, transport, "agent-1", CreateProvider(repo), new SchemaRegistry());

        var peer = new Uri("http://peer:8080");
        var applied = await engine.PullAndApplyAsync(peer);

        Assert.Equal(1, applied);

        var cursor = await log.GetCursorAsync(peer.ToString());
        Assert.NotNull(cursor);
        Assert.Equal(batch.Timestamp, cursor!.LastSyncTime);
        Assert.Equal(taskId, cursor.LastOperationId);
    }

    [Fact]
    public async Task PullAndApplyAsync_WhenPartialFailure_DoesNotAdvanceCursor()
    {
        var peer = new Uri("http://peer:8080");
        var now = DateTime.UtcNow;

        var goodId = Guid.NewGuid();
        var badId = Guid.NewGuid();

        var batch = new ChangeBatch
        {
            Id = Guid.NewGuid(),
            Timestamp = now,
            Changes =
            [
                new SyncEntity
                {
                    Id = goodId,
                    TypeName = TaskItemTypeName,
                    SchemaVersion = 1,
                    PayloadUtf8 = TestPayloads.Utf8(new TaskItem { Id = goodId, Title = "ok", Priority = 1 }),
                    UpdatedAt = now,
                    IsDeleted = false,
                    Version = 1
                },
                new SyncEntity
                {
                    Id = badId,
                    TypeName = "UnknownType",
                    SchemaVersion = 1,
                    PayloadUtf8 = TestPayloads.Utf8("{}"),
                    UpdatedAt = now,
                    IsDeleted = false,
                    Version = 1
                }
            ]
        };

        var log = new FakeChangeLogStore();
        var transport = new FakeTransport { PullBatch = batch };
        var repo = new FakeSyncRepository<TaskItem>();
        var engine = new SyncEngine(log, transport, "agent-1", CreateProvider(repo), new SchemaRegistry());

        var applied = await engine.PullAndApplyAsync(peer);

        Assert.Equal(1, applied);
        Assert.Null(await log.GetCursorAsync(peer.ToString()));
    }

    [Fact]
    public async Task PushAsync_NoLocalChanges_ReturnsZeroAndFalse()
    {
        var transport = new FakeTransport { PushResult = true };
        var log = new FakeChangeLogStore();
        var repo = new FakeSyncRepository<TaskItem>();
        var engine = new SyncEngine(log, transport, "agent-x", CreateProvider(repo), new SchemaRegistry());

        var result = await engine.PushAsync(new Uri("http://peer1:8080"));

        Assert.Equal(0, result.ChangesCount);
        Assert.False(result.Success);
    }

    [Fact]
    public async Task PushAsync_WithLocalChanges_PushesAndUpdatesPushCursor()
    {
        var transport = new FakeTransport();
        var log = new FakeChangeLogStore();
        var repo = new FakeSyncRepository<TaskItem>();
        var engine = new SyncEngine(log, transport, "agent-x", CreateProvider(repo), new SchemaRegistry());

        var batch = CreateBatch(Guid.NewGuid(), 1, TestPayloads.Utf8(new { Title = "A", Priority = 1 }));
        await log.SaveBatchAsync(batch);

        var peer = new Uri("http://peer1:8080");
        var result = await engine.PushAsync(peer);

        Assert.True(result.Success);
        Assert.Equal(1, result.ChangesCount);
        Assert.NotNull(transport.PushedBatch);

        var cursor = await log.GetCursorAsync($"{peer}_push");
        Assert.NotNull(cursor);
        Assert.Equal(batch.Timestamp, cursor!.LastSyncTime);
    }

    [Fact]
    public async Task PushAsync_WhenTransportReturnsFalse_DoesNotAdvanceCursor()
    {
        var transport = new FakeTransport { PushResult = false };
        var log = new FakeChangeLogStore();
        var repo = new FakeSyncRepository<TaskItem>();
        var engine = new SyncEngine(log, transport, "agent-x", CreateProvider(repo), new SchemaRegistry());

        var batch = CreateBatch(Guid.NewGuid(), 1, TestPayloads.Utf8(new { Title = "A", Priority = 1 }));
        await log.SaveBatchAsync(batch);

        var result = await engine.PushAsync(new Uri("http://peer1:8080"));

        Assert.Equal(0, result.ChangesCount);
        Assert.False(result.Success);
        Assert.Null(await log.GetCursorAsync("http://peer1:8080_push"));
    }

    [Fact]
    public async Task ApplyBatchAsync_WhenAlreadyApplied_ReturnsZero()
    {
        var log = new FakeChangeLogStore();
        var transport = new FakeTransport();
        var repo = new FakeSyncRepository<TaskItem>();
        var engine = new SyncEngine(log, transport, "agent-1", CreateProvider(repo), new SchemaRegistry());

        var batch = CreateBatch(
            Guid.NewGuid(),
            1,
            TestPayloads.Utf8(new TaskItem { Id = Guid.NewGuid(), Title = "x", Priority = 1 }));

        await log.SaveBatchAsync(batch);

        var applied = await engine.ApplyBatchAsync(batch);

        Assert.Equal(0, applied);
        Assert.Single(log.SavedBatches);
    }

    [Fact]
    public async Task ApplyBatchAsync_KnownType_CallsRepositoryApplyIncomingAsync()
    {
        var taskId = Guid.NewGuid();
        var batch = CreateBatch(
            taskId,
            1,
            TestPayloads.Utf8(new TaskItem { Id = taskId, Title = "test", Priority = 2 }));

        var log = new FakeChangeLogStore();
        var transport = new FakeTransport();
        var repo = new FakeSyncRepository<TaskItem>();
        var engine = new SyncEngine(log, transport, "agent-1", CreateProvider(repo), new SchemaRegistry());

        var applied = await engine.ApplyBatchAsync(batch);

        Assert.Equal(1, applied);
        Assert.True(await log.HasAppliedAsync(batch.Id));
        Assert.Single(log.SavedBatches);
        Assert.NotNull(await repo.GetByIdAsync(taskId));
    }

    [Fact]
    public async Task ApplyBatchAsync_UnknownType_SkipsEntity()
    {
        var batch = new ChangeBatch
        {
            Id = Guid.NewGuid(),
            Timestamp = DateTime.UtcNow,
            Changes =
            [
                new SyncEntity
                {
                    Id = Guid.NewGuid(),
                    TypeName = "UnknownType",
                    SchemaVersion = 1,
                    PayloadUtf8 = TestPayloads.Utf8("{}"),
                    UpdatedAt = DateTime.UtcNow,
                    IsDeleted = false,
                    Version = 1
                }
            ]
        };

        var log = new FakeChangeLogStore();
        var transport = new FakeTransport();
        var repo = new FakeSyncRepository<TaskItem>();
        var engine = new SyncEngine(log, transport, "agent-1", CreateProvider(repo), new SchemaRegistry());

        var applied = await engine.ApplyBatchAsync(batch);

        Assert.Equal(0, applied);
        Assert.Empty(log.SavedBatches);
    }

    [Fact]
    public async Task PullAndApplyAsync_UnknownSchema_FetchesSchema()
    {
        var taskId = Guid.NewGuid();
        var batch = CreateBatch(
            taskId,
            2,
            TestPayloads.Utf8(new TaskItem { Id = taskId, Title = "test", Priority = 1 }));

        var log = new FakeChangeLogStore();
        var transport = new FakeTransport
        {
            PullBatch = batch,
            SchemaToReturn = new SchemaDefinition
            {
                TypeName = TaskItemTypeName,
                Version = 2,
                ClrTypeName = typeof(TaskItem).AssemblyQualifiedName!
            }
        };

        var schemaManager = new SchemaRegistry();
        var repo = new FakeSyncRepository<TaskItem>();
        var engine = new SyncEngine(log, transport, "agent-1", CreateProvider(repo), schemaManager);

        var applied = await engine.PullAndApplyAsync(new Uri("http://peer:8080"));

        Assert.Equal(1, applied);
        Assert.Single(transport.SchemaRequests);
        Assert.NotNull(schemaManager.Get(TaskItemTypeName, 2));
    }

    [Fact]
    public async Task ApplyBatchAsync_DeletedEntity_CallsDeleteAsync()
    {
        var taskId = Guid.NewGuid();
        var repo = new FakeSyncRepository<TaskItem>();
        await repo.AddAsync(new TaskItem { Id = taskId, Title = "alive", Priority = 1 });

        var batch = new ChangeBatch
        {
            Id = Guid.NewGuid(),
            Timestamp = DateTime.UtcNow,
            Changes =
            [
                new SyncEntity
                {
                    Id = taskId,
                    TypeName = TaskItemTypeName,
                    SchemaVersion = 1,
                    PayloadUtf8 = TestPayloads.Utf8("{}"),
                    UpdatedAt = DateTime.UtcNow,
                    IsDeleted = true,
                    Version = 2
                }
            ]
        };

        var log = new FakeChangeLogStore();
        var transport = new FakeTransport();
        var engine = new SyncEngine(log, transport, "agent-1", CreateProvider(repo), new SchemaRegistry());

        var applied = await engine.ApplyBatchAsync(batch);

        Assert.Equal(1, applied);
        Assert.True(await log.HasAppliedAsync(batch.Id));
        Assert.Single(log.SavedBatches);
        Assert.Null(await repo.GetByIdAsync(taskId));
    }

    private static IServiceProvider CreateProvider<T>(FakeSyncRepository<T> repo) where T : class, new()
    {
        var services = new ServiceCollection();

        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["SyncFlow:PullLimit"] = "1000",
                ["SyncFlow:PushBatchSize"] = "1000",
                ["SyncFlow:PushRetries"] = "1",
                ["SyncFlow:PushRetryDelaySeconds"] = "0"
            })
            .Build();

        services.AddSingleton<IConfiguration>(configuration);
        services.AddSingleton<ISyncCommandRepository<T>>(repo);

        return services.BuildServiceProvider();
    }

    private static ChangeBatch CreateBatch(Guid id, int schemaVersion, byte[] payload, DateTime? timestamp = null)
    {
        var entity = new SyncEntity
        {
            Id = id,
            TypeName = TaskItemTypeName,
            SchemaVersion = schemaVersion,
            PayloadUtf8 = payload,
            UpdatedAt = timestamp ?? DateTime.UtcNow,
            IsDeleted = false,
            Version = 1
        };

        return new ChangeBatch
        {
            Id = Guid.NewGuid(),
            Timestamp = timestamp ?? DateTime.UtcNow,
            Changes = [entity]
        };
    }
}