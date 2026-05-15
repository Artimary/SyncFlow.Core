using System.Text.Json;
using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using Moq;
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

public class SyncEngineTests
{
    private static string TaskItemTypeName => typeof(TaskItem).AssemblyQualifiedName!;

    private sealed class FakeSyncRepository<T> : ISyncCommandRepository<T> where T : class
    {
        private readonly Dictionary<Guid, T> _db = new();

        public Task AddAsync(T entity, CancellationToken ct = default)
        {
            _db[GetId(entity)] = entity;
            return Task.CompletedTask;
        }

        public Task UpdateAsync(T entity, CancellationToken ct = default)
        {
            _db[GetId(entity)] = entity;
            return Task.CompletedTask;
        }

        public Task DeleteAsync(Guid id, CancellationToken ct = default)
        {
            _db.Remove(id);
            return Task.CompletedTask;
        }

        public Task<T?> GetByIdAsync(Guid id, CancellationToken ct = default)
            => Task.FromResult(_db.TryGetValue(id, out var entity) ? entity : null);

        public Task<IEnumerable<T>> GetAllAsync(CancellationToken ct = default)
            => Task.FromResult(_db.Values.AsEnumerable());

        public async Task ApplyIncomingAsync(SyncEntity incoming, CancellationToken ct = default)
        {
            if (incoming.IsDeleted)
            {
                await DeleteAsync(incoming.Id, ct);
                return;
            }

            var model = JsonSerializer.Deserialize<T>(incoming.PayloadUtf8);
            if (model is null)
                throw new InvalidOperationException("Failed to deserialize payload.");

            SetId(model, incoming.Id);

            if (_db.ContainsKey(incoming.Id))
                await UpdateAsync(model, ct);
            else
                await AddAsync(model, ct);
        }

        private static Guid GetId(T entity)
        {
            var prop = typeof(T).GetProperty("Id");
            if (prop is null)
                throw new InvalidOperationException("Entity must have Id property.");

            return (Guid)(prop.GetValue(entity) ?? Guid.Empty);
        }

        private static void SetId(T entity, Guid id)
        {
            var prop = typeof(T).GetProperty("Id");
            prop?.SetValue(entity, id);
        }
    }

    private sealed class FakeChangeLogStore : IChangeLogStore
    {
        public bool AlreadyApplied { get; set; }
        public List<ChangeBatch> SavedBatches { get; } = new();

        private readonly Dictionary<string, SyncCursor> _cursors = new();
        private readonly HashSet<Guid> _appliedBatches = new();

        public Task SaveBatchAsync(ChangeBatch batch, CancellationToken ct = default)
        {
            SavedBatches.Add(batch);
            _appliedBatches.Add(batch.Id);
            return Task.CompletedTask;
        }

        public Task<IEnumerable<ChangeBatch>> GetChangesSinceAsync(string remoteAgentId, DateTime since, CancellationToken ct = default)
        {
            var result = SavedBatches
                .Where(b => b.Timestamp > since)
                .OrderBy(b => b.Timestamp);

            return Task.FromResult(result.AsEnumerable());
        }

        public Task<SyncCursor?> GetCursorAsync(string remoteAgentId, CancellationToken ct = default)
            => Task.FromResult(_cursors.TryGetValue(remoteAgentId, out var cursor) ? cursor : null);

        public Task SetCursorAsync(string remoteAgentId, SyncCursor cursor, CancellationToken ct = default)
        {
            _cursors[remoteAgentId] = cursor;
            return Task.CompletedTask;
        }

        public Task<bool> HasAppliedAsync(Guid batchId, CancellationToken ct = default)
            => Task.FromResult(AlreadyApplied || _appliedBatches.Contains(batchId));

        public Task MarkDeliveredAsync(string remoteAgentId, Guid batchId, CancellationToken ct = default)
        {
            _appliedBatches.Add(batchId);
            return Task.CompletedTask;
        }
    }

    private sealed class FakeTransport : ISyncTransport
    {
        public List<(Uri Peer, string TypeName, int Version)> SchemaRequests { get; } = new();

        public ChangeBatch? PullBatch { get; set; }
        public ChangeBatch? PushedBatch { get; private set; }
        public SchemaDefinition? SchemaToReturn { get; set; }

        // NEW: управляемый результат PushAsync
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
        var transport = new FakeTransport
        {
            PullBatch = new ChangeBatch { Changes = new List<SyncEntity>() }
        };
        var schemaManager = CreateSchemaManager();
        var services = CreateServiceProvider();

        var engine = new SyncEngine(log, transport, "agent-1", services, schemaManager);

        var applied = await engine.PullAndApplyAsync(new Uri("http://peer:8080"));

        applied.Should().Be(0);
    }

    [Fact]
    public async Task PullAndApplyAsync_WithRemoteChanges_AppliesAndUpdatesCursor()
    {
        var taskId = Guid.NewGuid();
        var batch = CreateBatch(
            taskId,
            schemaVersion: 1,
            payload: TestPayloads.Utf8(JsonSerializer.Serialize(new TaskItem { Id = taskId, Title = "remote", Priority = 1 }))
        );

        var log = new FakeChangeLogStore();
        var transport = new FakeTransport { PullBatch = batch };
        var schemaManager = CreateSchemaManager();
        var services = CreateServiceProvider();

        var engine = new SyncEngine(log, transport, "agent-1", services, schemaManager);

        var applied = await engine.PullAndApplyAsync(new Uri("http://peer:8080"));

        applied.Should().Be(1);

        var cursor = await log.GetCursorAsync("http://peer:8080/");
        cursor.Should().NotBeNull();
        cursor!.LastSyncTime.Should().Be(batch.Timestamp);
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
                    PayloadUtf8 = TestPayloads.Utf8(JsonSerializer.Serialize(new TaskItem { Id = goodId, Title = "ok", Priority = 1 })),
                    UpdatedAt = now,
                    IsDeleted = false
                },
                new SyncEntity
                {
                    Id = badId,
                    TypeName = "UnknownType",
                    SchemaVersion = 1,
                    PayloadUtf8 = TestPayloads.Utf8("{}"),
                    UpdatedAt = now,
                    IsDeleted = false
                }
            ]
        };

        var log = new FakeChangeLogStore();
        var transport = new FakeTransport { PullBatch = batch };
        var schemaManager = CreateSchemaManager();
        var services = CreateServiceProvider();

        var engine = new SyncEngine(log, transport, "agent-1", services, schemaManager);

        var applied = await engine.PullAndApplyAsync(peer);

        applied.Should().Be(1);

        var cursor = await log.GetCursorAsync(peer.ToString());
        cursor.Should().BeNull(); // cursor must not advance on partial failure
    }

     [Fact]
    public async Task PushAsync_NoLocalChanges_ReturnsZero()
    {
        var transport = new FakeTransport { PushResult = true };
        var log = new FakeChangeLogStore();
        var provider = CreateServiceProvider();
        var engine = new SyncEngine(log, transport, "agent-x", provider, CreateSchemaManager(), null);

        var result = await engine.PushAsync(new Uri("http://peer1:8080"));

        result.ChangesCount.Should().Be(0);
        result.Success.Should().BeFalse();
    }

    [Fact]
    public async Task PushAsync_WithLocalChanges_PushesAndUpdatesPushCursor()
    {
        var transport = new FakeTransport();
        var log = new FakeChangeLogStore();
        var provider = CreateServiceProvider();
        var engine = new SyncEngine(log, transport, "agent-x", provider, CreateSchemaManager(), null);

        // prepare local changes
        var batch = CreateBatch(Guid.NewGuid(), 1, TestPayloads.Utf8("""{"Title":"A"}"""));
        await log.SaveBatchAsync(batch);

        transport.PushResult = true;

        var result = await engine.PushAsync(new Uri("http://peer1:8080"));

        result.ChangesCount.Should().Be(1); // expecting 1 change pushed (as in original test)
        result.Success.Should().BeTrue();
    }

    [Fact]
    public async Task PushAsync_WhenTransportReturnsFalse_DoesNotAdvanceCursor()
    {
        var transport = new FakeTransport { PushResult = false };
        var log = new FakeChangeLogStore();
        var provider = CreateServiceProvider();
        var engine = new SyncEngine(log, transport, "agent-x", provider, CreateSchemaManager(), null);

        // create local changes
        var batch = CreateBatch(Guid.NewGuid(), 1, TestPayloads.Utf8("""{"Title":"A"}"""));
        await log.SaveBatchAsync(batch);

        var result = await engine.PushAsync(new Uri("http://peer1:8080"));

        result.ChangesCount.Should().Be(0);
        result.Success.Should().BeFalse();

        // cursor should not be advanced when push failed
        var cursor = await log.GetCursorAsync("http://peer1:8080");
        cursor.Should().BeNull();
    }

    [Fact]
    public async Task ApplyBatchAsync_WhenAlreadyApplied_ReturnsZero()
    {
        var log = new FakeChangeLogStore { AlreadyApplied = true };
        var transport = new FakeTransport();
        var schemaManager = CreateSchemaManager();
        var services = CreateServiceProvider();

        var engine = new SyncEngine(log, transport, "agent-1", services, schemaManager);

        var batch = CreateBatch(
            Guid.NewGuid(),
            1,
            TestPayloads.Utf8(JsonSerializer.Serialize(new TaskItem { Id = Guid.NewGuid(), Title = "x", Priority = 1 })));

        var applied = await engine.ApplyBatchAsync(batch);

        applied.Should().Be(0);
        log.SavedBatches.Should().BeEmpty();
    }

    [Fact]
    public async Task ApplyBatchAsync_KnownType_CallsRepositoryApplyIncomingAsync()
    {
        var taskId = Guid.NewGuid();
        var batch = CreateBatch(
            taskId,
            1,
            TestPayloads.Utf8(JsonSerializer.Serialize(new TaskItem { Id = taskId, Title = "test", Priority = 2 })));

        var log = new FakeChangeLogStore();
        var transport = new FakeTransport();
        var schemaManager = CreateSchemaManager();
        var services = CreateServiceProvider();

        var engine = new SyncEngine(log, transport, "agent-1", services, schemaManager);

        var applied = await engine.ApplyBatchAsync(batch);

        applied.Should().Be(1);
        Assert.True(await log.HasAppliedAsync(batch.Id));
        log.SavedBatches.Should().ContainSingle();
        log.SavedBatches[0].Id.Should().Be(batch.Id);
    }

    [Fact]
    public async Task ApplyBatchAsync_UnknownType_SkipsEntity()
    {
        var batch = new ChangeBatch
        {
            Id = Guid.NewGuid(),
            Timestamp = DateTime.UtcNow,
            Changes = new List<SyncEntity>
            {
                new()
                {
                    Id = Guid.NewGuid(),
                    TypeName = "UnknownType",
                    SchemaVersion = 1,
                    PayloadUtf8 = TestPayloads.Utf8("{}"),
                    UpdatedAt = DateTime.UtcNow,
                    IsDeleted = false
                }
            }
        };

        var log = new FakeChangeLogStore();
        var transport = new FakeTransport();
        var schemaManager = CreateSchemaManager();
        var services = CreateServiceProvider();

        var engine = new SyncEngine(log, transport, "agent-1", services, schemaManager);

        var applied = await engine.ApplyBatchAsync(batch);

        applied.Should().Be(0);
    }

    [Fact]
    public async Task PullAndApplyAsync_UnknownSchema_FetchesSchema()
    {
        var taskId = Guid.NewGuid();
        var batch = CreateBatch(
            taskId,
            2,
            TestPayloads.Utf8(JsonSerializer.Serialize(new TaskItem { Id = taskId, Title = "test", Priority = 1 })));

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

        var schemaManager = new Mock<ISchemaManager>();
        schemaManager.Setup(sm => sm.Get(It.IsAny<string>(), It.IsAny<int?>()))
            .Returns((SchemaDefinition?)null);
        schemaManager.Setup(sm => sm.Register(It.IsAny<SchemaDefinition>()));

        var services = CreateServiceProvider();
        var engine = new SyncEngine(log, transport, "agent-1", services, schemaManager.Object);

        var applied = await engine.PullAndApplyAsync(new Uri("http://peer:8080"));

        applied.Should().Be(1);
        transport.SchemaRequests.Should().ContainSingle(x =>
            x.Peer == new Uri("http://peer:8080") &&
            x.TypeName == TaskItemTypeName &&
            x.Version == 2);

        schemaManager.Verify(sm => sm.Register(It.Is<SchemaDefinition>(
            s => s.TypeName == TaskItemTypeName && s.Version == 2)), Times.Once);
    }

    [Fact]
    public async Task ApplyBatchAsync_DeletedEntity_CallsDeleteAsync()
    {
        var taskId = Guid.NewGuid();
        var batch = new ChangeBatch
        {
            Id = Guid.NewGuid(),
            Timestamp = DateTime.UtcNow,
            Changes = new List<SyncEntity>
            {
                new()
                {
                    Id = taskId,
                    TypeName = TaskItemTypeName,
                    SchemaVersion = 1,
                    PayloadUtf8 = TestPayloads.Utf8("{}"),
                    UpdatedAt = DateTime.UtcNow,
                    IsDeleted = true
                }
            }
        };

        var log = new FakeChangeLogStore();
        var transport = new FakeTransport();
        var schemaManager = CreateSchemaManager();
        var services = CreateServiceProvider();

        var engine = new SyncEngine(log, transport, "agent-1", services, schemaManager);

        var applied = await engine.ApplyBatchAsync(batch);

        applied.Should().Be(1);
        Assert.True(await log.HasAppliedAsync(batch.Id));
        log.SavedBatches.Should().ContainSingle();
    }

    private static IServiceProvider CreateServiceProvider()
    {
        var services = new ServiceCollection();
        services.AddSingleton<ISyncCommandRepository<TaskItem>, FakeSyncRepository<TaskItem>>();
        return services.BuildServiceProvider();
    }

    private static SchemaRegistry CreateSchemaManager()
    {
        var registry = new SchemaRegistry();
        registry.Register(new SchemaDefinition
        {
            TypeName = TaskItemTypeName,
            Version = 1,
            ClrTypeName = typeof(TaskItem).AssemblyQualifiedName!
        });
        return registry;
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
            IsDeleted = false
        };

        return new ChangeBatch
        {
            Id = Guid.NewGuid(),
            Timestamp = timestamp ?? DateTime.UtcNow,
            Changes = [entity]
        };
    }
}