using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;
using SyncFlow.Core.Sync;
using Xunit;
using System.Text.Json;

namespace SyncFlow.Core.Tests;

public class SyncEngineTests
{
    [Fact]
    public async Task PullAndApplyAsync_NoRemoteChanges_ReturnsZero()
    {
        var log = new FakeChangeLogStore();
        var adapter = new FakeEntityAdapter();
        var resolver = new FakeResolver((l, i) => i);
        var transport = new FakeTransport { PulledBatch = new ChangeBatch { Id = Guid.NewGuid(), Changes = new List<SyncEntity>() } };

        var engine = new SyncEngine<TestEntity>(log, adapter, resolver, transport, "agent-1");

        var applied = await engine.PullAndApplyAsync(new Uri("http://peer"));

        Assert.Equal(0, applied);
        Assert.False(log.SetCursorCalled);
    }

    [Fact]
    public async Task PullAndApplyAsync_WithRemoteChanges_AppliesAndUpdatesCursor()
    {
        var entity = new TestEntity { Id = Guid.NewGuid(), Name = "remote" };
        var batch = new ChangeBatch { Id = Guid.NewGuid(), Changes = new List<SyncEntity> { entity } };

        var log = new FakeChangeLogStore();
        var adapter = new FakeEntityAdapter();
        var resolver = new FakeResolver((l, i) => i);
        var transport = new FakeTransport { PulledBatch = batch };

        var engine = new SyncEngine<TestEntity>(log, adapter, resolver, transport, "agent-1");

        var applied = await engine.PullAndApplyAsync(new Uri("http://peer"));

        Assert.Equal(1, applied);
        Assert.True(log.SetCursorCalled);
        Assert.NotNull(await adapter.GetByIdAsync(entity.Id));
    }

    [Fact]
    public async Task PushAsync_NoLocalChanges_ReturnsZero_AndDoesNotPush()
    {
        var log = new FakeChangeLogStore();
        var adapter = new FakeEntityAdapter();
        var resolver = new FakeResolver((l, i) => i);
        var transport = new FakeTransport();

        var engine = new SyncEngine<TestEntity>(log, adapter, resolver, transport, "agent-1");

        var pushed = await engine.PushAsync(new Uri("http://peer"));

        Assert.Equal(0, pushed);
        Assert.Null(transport.PushedBatch);
        Assert.False(log.SetCursorCalled);
    }

    [Fact]
    public async Task PushAsync_WithLocalChanges_PushesAndUpdatesPushCursor()
    {
        var e1 = new TestEntity { Id = Guid.NewGuid(), Name = "a" };
        var e2 = new TestEntity { Id = Guid.NewGuid(), Name = "b" };

        var log = new FakeChangeLogStore
        {
            ChangesSince = new List<ChangeBatch>
            {
                new() { Id = Guid.NewGuid(), Changes = new List<SyncEntity> { e1 } },
                new() { Id = Guid.NewGuid(), Changes = new List<SyncEntity> { e2 } }
            }
        };

        var adapter = new FakeEntityAdapter();
        var resolver = new FakeResolver((l, i) => i);
        var transport = new FakeTransport();

        var engine = new SyncEngine<TestEntity>(log, adapter, resolver, transport, "agent-1");

        var pushed = await engine.PushAsync(new Uri("http://peer"));

        Assert.Equal(2, pushed);
        Assert.NotNull(transport.PushedBatch);
        Assert.Equal(2, transport.PushedBatch!.Changes.Count);
        Assert.True(log.SetCursorCalled);
        Assert.Contains(log.CursorKeysSet, k => k.Contains("_push"));
    }

    [Fact]
    public async Task ApplyBatchAsync_WhenAlreadyApplied_ReturnsZero()
    {
        var log = new FakeChangeLogStore { AlreadyApplied = true };
        var adapter = new FakeEntityAdapter();
        var resolver = new FakeResolver((l, i) => i);
        var transport = new FakeTransport();
        var engine = new SyncEngine<TestEntity>(log, adapter, resolver, transport, "agent-1");

        var batch = new ChangeBatch
        {
            Id = Guid.NewGuid(),
            Changes = new List<SyncEntity> { new TestEntity { Id = Guid.NewGuid(), Name = "x" } }
        };

        var applied = await engine.ApplyBatchAsync(batch);

        Assert.Equal(0, applied);
        Assert.False(log.MarkDeliveredCalled);
        Assert.False(log.SaveBatchCalled);
    }

    [Fact]
    public async Task ApplyBatchAsync_AddUpdateDelete_FlowsAreHandled()
    {
        var idAdd = Guid.NewGuid();
        var idUpdate = Guid.NewGuid();
        var idDelete = Guid.NewGuid();

        var log = new FakeChangeLogStore();
        var adapter = new FakeEntityAdapter();
        await adapter.AddAsync(new TestEntity { Id = idUpdate, Name = "old" });
        await adapter.AddAsync(new TestEntity { Id = idDelete, Name = "to-delete" });

        var resolver = new FakeResolver((local, incoming) => incoming);
        var transport = new FakeTransport();
        var engine = new SyncEngine<TestEntity>(log, adapter, resolver, transport, "agent-1");

        var batch = new ChangeBatch
        {
            Id = Guid.NewGuid(),
            Changes = new List<SyncEntity>
            {
                new TestEntity { Id = idAdd, Name = "new" },                            // add
                new TestEntity { Id = idUpdate, Name = "updated" },                     // update
                new TestEntity { Id = idDelete, Name = "deleted", IsDeleted = true }    // delete
            }
        };

        var applied = await engine.ApplyBatchAsync(batch);

        Assert.Equal(3, applied);
        Assert.NotNull(await adapter.GetByIdAsync(idAdd));
        Assert.Equal("updated", (await adapter.GetByIdAsync(idUpdate))!.Name);
        Assert.Null(await adapter.GetByIdAsync(idDelete));
        Assert.True(log.MarkDeliveredCalled);
        Assert.True(log.SaveBatchCalled);
    }

    [Fact]
    public async Task ApplyBatchAsync_UsesPayloadFallback_WhenIncomingIsBaseSyncEntity()
    {
        var id = Guid.NewGuid();
        var payload = JsonSerializer.Serialize(new TestEntity { Id = id, Name = "from-payload" });

        var baseEntity = new SyncEntity
        {
            Id = id,
            Payload = payload,
            IsDeleted = false
        };

        var batch = new ChangeBatch
        {
            Id = Guid.NewGuid(),
            Changes = new List<SyncEntity> { baseEntity }
        };

        var log = new FakeChangeLogStore();
        var adapter = new FakeEntityAdapter();
        var resolver = new FakeResolver((l, i) => i);
        var transport = new FakeTransport();
        var engine = new SyncEngine<TestEntity>(log, adapter, resolver, transport, "agent-1");

        var applied = await engine.ApplyBatchAsync(batch);

        Assert.Equal(1, applied);
        var stored = await adapter.GetByIdAsync(id);
        Assert.NotNull(stored);
        Assert.Equal("from-payload", stored!.Name);
    }

    private sealed record class TestEntity : SyncEntity
    {
        public string Name { get; set; } = string.Empty;
    }

    private sealed class FakeResolver : IConflictResolver<TestEntity>
    {
        private readonly Func<TestEntity?, TestEntity, TestEntity?> _fn;
        public FakeResolver(Func<TestEntity?, TestEntity, TestEntity?> fn) => _fn = fn;
        public TestEntity Resolve(TestEntity? local, TestEntity incoming) => _fn(local, incoming)!;
    }

    private sealed class FakeEntityAdapter : IEntityAdapter<TestEntity>
    {
        private readonly Dictionary<Guid, TestEntity> _db = new();

        public Task<TestEntity?> GetByIdAsync(Guid id)
            => Task.FromResult(_db.TryGetValue(id, out var e) ? e : null);

        public Task<IEnumerable<TestEntity>> GetAllAsync()
            => Task.FromResult<IEnumerable<TestEntity>>(_db.Values.ToList());

        // Если в интерфейсе другой тип (например long? / int / int?), поменяйте только эту строку.
        public Task<long> GetLastVersionAsync(Guid id)
            => Task.FromResult(0L);

        public Task AddAsync(TestEntity entity)
        {
            _db[entity.Id] = entity;
            return Task.CompletedTask;
        }

        public Task UpdateAsync(TestEntity entity)
        {
            _db[entity.Id] = entity;
            return Task.CompletedTask;
        }

        public Task DeleteAsync(Guid id)
        {
            _db.Remove(id);
            return Task.CompletedTask;
        }
    }

    private sealed class FakeTransport : ISyncTransport
    {
        public ChangeBatch? PulledBatch { get; set; }
        public ChangeBatch? PushedBatch { get; private set; }

        // В интерфейсе: Task<ChangeBatch?>
        public Task<ChangeBatch?> PullAsync(Uri peer, DateTime? since = null, CancellationToken ct = default)
            => Task.FromResult(PulledBatch ?? new ChangeBatch { Id = Guid.NewGuid(), Changes = new List<SyncEntity>() });

        // В интерфейсе: Task<bool>
        public Task<bool> PushAsync(Uri peer, ChangeBatch batch, CancellationToken ct = default)
        {
            PushedBatch = batch;
            return Task.FromResult(true);
        }

        public Task<SchemaDefinition?> GetSchemaAsync(Uri peer, string typeName, int version, CancellationToken ct = default)
            => Task.FromResult<SchemaDefinition?>(null);
    }

    private sealed class FakeChangeLogStore : IChangeLogStore
    {
        public bool AlreadyApplied { get; set; }
        public bool MarkDeliveredCalled { get; private set; }
        public bool SaveBatchCalled { get; private set; }
        public bool SetCursorCalled { get; private set; }
        public List<string> CursorKeysSet { get; } = new();

        public List<ChangeBatch> ChangesSince { get; set; } = new();

        private readonly Dictionary<string, SyncCursor> _cursors = new();

        public Task SaveBatchAsync(ChangeBatch batch, CancellationToken ct = default)
        {
            SaveBatchCalled = true;
            return Task.CompletedTask;
        }

        // В интерфейсе есть CancellationToken
        public Task<IEnumerable<ChangeBatch>> GetChangesSinceAsync(string agentId, DateTime since, CancellationToken ct = default)
            => Task.FromResult<IEnumerable<ChangeBatch>>(ChangesSince);

        public Task<bool> HasAppliedAsync(Guid batchId, CancellationToken ct = default)
            => Task.FromResult(AlreadyApplied);

        public Task MarkDeliveredAsync(Guid batchId, CancellationToken ct = default)
        {
            MarkDeliveredCalled = true;
            return Task.CompletedTask;
        }

        public Task<SyncCursor?> GetCursorAsync(string key, CancellationToken ct = default)
            => Task.FromResult(_cursors.TryGetValue(key, out var c) ? c : null);

        public Task SetCursorAsync(string key, SyncCursor cursor, CancellationToken ct = default)
        {
            _cursors[key] = cursor;
            SetCursorCalled = true;
            CursorKeysSet.Add(key);
            return Task.CompletedTask;
        }
    }
}