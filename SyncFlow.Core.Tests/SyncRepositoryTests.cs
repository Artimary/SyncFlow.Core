using System.Reflection;
using System.Text.Json;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.ConflictResolution;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Classes;
using SyncFlow.Core.SchemaManagement.Interfaces;
using SyncFlow.Core.Sync;
using Xunit;

namespace SyncFlow.Core.Tests;

public sealed class SyncRepositoryTests
{
    public sealed class NoteItem
    {
        public Guid Id { get; set; }
        public string Title { get; set; } = string.Empty;
        public int Priority { get; set; }
    }

    private static string CanonicalTypeName => typeof(NoteItem).FullName!;

    private sealed class FakeEntityAdapter<T> : IEntityAdapter<T>, IBatchEntityAdapter<T> where T : class
    {
        private readonly Dictionary<Guid, T> _items = new();
        private readonly Dictionary<Guid, long> _versions = new();

        public Task<T?> GetByIdAsync(Guid id)
            => Task.FromResult(_items.TryGetValue(id, out var entity) ? entity : null);

        public Task<IEnumerable<T>> GetByIdsAsync(IEnumerable<Guid> ids, CancellationToken ct = default)
            => Task.FromResult(ids.Select(id => _items.TryGetValue(id, out var entity) ? entity : null).OfType<T>());

        public Task<IEnumerable<T>> GetAllAsync()
            => Task.FromResult<IEnumerable<T>>(_items.Values.ToArray());

        public Task AddAsync(T entity)
        {
            var id = GetId(entity);
            _items[id] = entity;
            _versions.TryAdd(id, 0);
            return Task.CompletedTask;
        }

        public Task UpdateAsync(T entity)
        {
            var id = GetId(entity);
            _items[id] = entity;
            _versions.TryAdd(id, 0);
            return Task.CompletedTask;
        }

        public Task DeleteAsync(Guid id, bool exists = true, CancellationToken ct = default)
        {
            if (exists)
                _items.Remove(id);

            return Task.CompletedTask;
        }

        public Task AddRangeAsync(IEnumerable<T> entities, CancellationToken ct = default)
        {
            foreach (var entity in entities)
            {
                var id = GetId(entity);
                _items[id] = entity;
                _versions.TryAdd(id, 0);
            }

            return Task.CompletedTask;
        }

        public Task UpdateRangeAsync(IEnumerable<T> entities, CancellationToken ct = default)
        {
            foreach (var entity in entities)
            {
                var id = GetId(entity);
                _items[id] = entity;
                _versions.TryAdd(id, 0);
            }

            return Task.CompletedTask;
        }

        public Task DeleteAsync(Guid id)
        {
            _items.Remove(id);
            return Task.CompletedTask;
        }

        public Task DeleteRangeAsync(IEnumerable<Guid> ids, CancellationToken ct = default)
        {
            foreach (var id in ids)
                _items.Remove(id);

            return Task.CompletedTask;
        }

        public Task SaveChangesAsync(CancellationToken ct = default)
            => Task.CompletedTask;

        public Task UpsertAsync(T entity, bool exists, CancellationToken ct = default)
        {
            var id = GetId(entity);
            _items[id] = entity;
            _versions.TryAdd(id, 0);
            return Task.CompletedTask;
        }

        public Task RestoreAsync(Guid id, byte[] payload, CancellationToken ct = default)
        {
            var entity = JsonSerializer.Deserialize<T>(payload)
                ?? throw new InvalidOperationException("Failed to deserialize restored entity.");

            SetId(entity, id);
            _items[id] = entity;
            _versions.TryAdd(id, 0);
            return Task.CompletedTask;
        }

        public Task<long> GetLastVersionAsync(Guid id)
            => Task.FromResult(_versions.TryGetValue(id, out var version) ? version : 0L);

        public Task<long> GetVersionAsync(Guid id, CancellationToken ct = default)
            => GetLastVersionAsync(id);

        public void SetVersion(Guid id, long version)
            => _versions[id] = version;

        public bool Contains(Guid id) => _items.ContainsKey(id);

        public T? this[Guid id] => _items.TryGetValue(id, out var entity) ? entity : null;

        private static Guid GetId(T entity)
        {
            var prop = typeof(T).GetProperty("Id", BindingFlags.Public | BindingFlags.Instance);
            if (prop?.PropertyType != typeof(Guid))
                throw new InvalidOperationException($"{typeof(T).Name} must have a Guid Id property.");

            return (Guid)(prop.GetValue(entity) ?? throw new InvalidOperationException("Id is null."));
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

    private sealed class FakePendingConflictStore : IPendingConflictStore
    {
        private readonly Dictionary<Guid, ConflictRecord> _items = new();

        public Task AddAsync(ConflictRecord record, CancellationToken ct = default)
        {
            _items[record.Id] = record;
            return Task.CompletedTask;
        }

        public Task UpdateAsync(ConflictRecord record, CancellationToken ct = default)
        {
            _items[record.Id] = record;
            return Task.CompletedTask;
        }

        public Task<ConflictRecord?> GetByIdAsync(Guid id, CancellationToken ct = default)
            => Task.FromResult(_items.TryGetValue(id, out var record) ? record : null);

        public Task<IEnumerable<ConflictRecord>> GetAllAsync(CancellationToken ct = default)
            => Task.FromResult<IEnumerable<ConflictRecord>>(_items.Values.OrderBy(x => x.CreatedAt).ToArray());

        public Task RemoveAsync(Guid id, CancellationToken ct = default)
        {
            _items.Remove(id);
            return Task.CompletedTask;
        }

        public Task<int> CountAsync(CancellationToken ct = default)
            => Task.FromResult(_items.Count);
    }

    private sealed class AlwaysIncomingResolver : IConflictResolver<SyncEntity>
    {
        public (SyncEntity? Result, ConflictResolutionAction Action) Resolve(SyncEntity? local, SyncEntity incoming)
            => (incoming, ConflictResolutionAction.AcceptIncoming);
    }

    private sealed class AlwaysLocalResolver : IConflictResolver<SyncEntity>
    {
        public (SyncEntity? Result, ConflictResolutionAction Action) Resolve(SyncEntity? local, SyncEntity incoming)
            => (local ?? incoming, ConflictResolutionAction.AcceptLocal);
    }

    private sealed class ManualResolver : IConflictResolver<SyncEntity>
    {
        public (SyncEntity? Result, ConflictResolutionAction Action) Resolve(SyncEntity? local, SyncEntity incoming)
            => (null, ConflictResolutionAction.NeedsManual);
    }

    [Fact]
    public async Task AddAsync_WritesBatchToLog_AndPersistsEntity()
    {
        var adapter = new FakeEntityAdapter<NoteItem>();
        var log = new FakeChangeLogStore();
        var repo = CreateRepository(adapter, log);

        var item = new NoteItem { Id = Guid.NewGuid(), Title = "A", Priority = 1 };

        await repo.AddAsync(item);

        Assert.Single(log.SavedBatches);
        var change = Assert.Single(log.SavedBatches[0].Changes);
        Assert.Equal(CanonicalTypeName, change.TypeName);
        Assert.Equal(item.Id, change.Id);
        Assert.False(change.IsDeleted);
        Assert.True(adapter.Contains(item.Id));
        Assert.Equal("A", adapter[item.Id]!.Title);
    }

    [Fact]
    public async Task AddRangeAsync_WritesOneBatchForMultipleEntities()
    {
        var adapter = new FakeEntityAdapter<NoteItem>();
        var log = new FakeChangeLogStore();
        var repo = CreateRepository(adapter, log);

        var items = new[]
        {
            new NoteItem { Id = Guid.NewGuid(), Title = "A", Priority = 1 },
            new NoteItem { Id = Guid.NewGuid(), Title = "B", Priority = 2 }
        };

        await repo.AddRangeAsync(items);

        Assert.Single(log.SavedBatches);
        Assert.Equal(2, log.SavedBatches[0].Changes.Count);
        Assert.All(items, item => Assert.True(adapter.Contains(item.Id)));
    }

    [Fact]
    public async Task UpdateAsync_WritesBatchToLog_AndIncrementsVersion()
    {
        var adapter = new FakeEntityAdapter<NoteItem>();
        var log = new FakeChangeLogStore();
        var repo = CreateRepository(adapter, log);

        var item = new NoteItem { Id = Guid.NewGuid(), Title = "B", Priority = 2 };
        await adapter.AddAsync(item);
        adapter.SetVersion(item.Id, 5);

        item.Title = "B2";
        await repo.UpdateAsync(item);

        Assert.Single(log.SavedBatches);
        var change = Assert.Single(log.SavedBatches[0].Changes);
        Assert.Equal(CanonicalTypeName, change.TypeName);
        Assert.Equal(6, change.Version);
        Assert.False(change.IsDeleted);
        Assert.Equal("B2", adapter[item.Id]!.Title);
    }

    [Fact]
    public async Task UpdateRangeAsync_WritesOneBatchForMultipleEntities()
    {
        var adapter = new FakeEntityAdapter<NoteItem>();
        var log = new FakeChangeLogStore();
        var repo = CreateRepository(adapter, log);

        var a = new NoteItem { Id = Guid.NewGuid(), Title = "A", Priority = 1 };
        var b = new NoteItem { Id = Guid.NewGuid(), Title = "B", Priority = 2 };

        await adapter.AddAsync(a);
        await adapter.AddAsync(b);

        a.Title = "A2";
        b.Title = "B2";

        await repo.UpdateRangeAsync([a, b]);

        Assert.Single(log.SavedBatches);
        Assert.Equal(2, log.SavedBatches[0].Changes.Count);
        Assert.Equal("A2", adapter[a.Id]!.Title);
        Assert.Equal("B2", adapter[b.Id]!.Title);
    }

    [Fact]
    public async Task DeleteAsync_WritesDeletedBatch_AndRemovesEntity()
    {
        var adapter = new FakeEntityAdapter<NoteItem>();
        var log = new FakeChangeLogStore();
        var repo = CreateRepository(adapter, log);

        var item = new NoteItem { Id = Guid.NewGuid(), Title = "C", Priority = 3 };
        await adapter.AddAsync(item);
        adapter.SetVersion(item.Id, 2);

        await repo.DeleteAsync(item.Id);

        Assert.Single(log.SavedBatches);
        var change = Assert.Single(log.SavedBatches[0].Changes);
        Assert.Equal(CanonicalTypeName, change.TypeName);
        Assert.True(change.IsDeleted);
        Assert.Equal(3, change.Version);
        Assert.False(adapter.Contains(item.Id));
    }

    [Fact]
    public async Task DeleteRangeAsync_WritesDeletedBatch_AndRemovesEntities()
    {
        var adapter = new FakeEntityAdapter<NoteItem>();
        var log = new FakeChangeLogStore();
        var repo = CreateRepository(adapter, log);

        var a = new NoteItem { Id = Guid.NewGuid(), Title = "A", Priority = 1 };
        var b = new NoteItem { Id = Guid.NewGuid(), Title = "B", Priority = 2 };

        await adapter.AddAsync(a);
        await adapter.AddAsync(b);

        await repo.DeleteRangeAsync([a.Id, b.Id]);

        Assert.Single(log.SavedBatches);
        Assert.Equal(2, log.SavedBatches[0].Changes.Count);
        Assert.False(adapter.Contains(a.Id));
        Assert.False(adapter.Contains(b.Id));
    }

    [Fact]
    public async Task ApplyIncomingBatchAsync_UpsertsAndDeletesEntities()
    {
        var adapter = new FakeEntityAdapter<NoteItem>();
        var log = new FakeChangeLogStore();
        var repo = CreateRepository(adapter, log);

        var id = Guid.NewGuid();

        var insert = CreateIncoming(id, "v1", 1, version: 1, isDeleted: false);
        await repo.ApplyIncomingBatchAsync([insert]);

        Assert.True(adapter.Contains(id));
        Assert.Equal("v1", adapter[id]!.Title);

        var update = CreateIncoming(id, "v2", 2, version: 2, isDeleted: false);
        await repo.ApplyIncomingBatchAsync([update]);

        Assert.Equal("v2", adapter[id]!.Title);

        var delete = CreateIncoming(id, "v3", 3, version: 3, isDeleted: true);
        await repo.ApplyIncomingBatchAsync([delete]);

        Assert.False(adapter.Contains(id));
    }

    [Fact]
    public async Task ApplyIncomingBatchAsync_WhenIncomingWins_OverwritesLocalEntity()
    {
        var adapter = new FakeEntityAdapter<NoteItem>();
        var log = new FakeChangeLogStore();
        var repo = CreateRepository(adapter, log, new AlwaysIncomingResolver());

        var id = Guid.NewGuid();
        var local = new NoteItem { Id = id, Title = "local", Priority = 1 };
        await adapter.AddAsync(local);
        adapter.SetVersion(id, 1);

        var incoming = CreateIncoming(id, "incoming", 2, version: 2, isDeleted: false);

        await repo.ApplyIncomingBatchAsync([incoming]);

        Assert.Equal("incoming", adapter[id]!.Title);
        Assert.Equal(2, adapter[id]!.Priority);
    }

    [Fact]
    public async Task ApplyIncomingBatchAsync_WhenLocalWins_KeepsLocalEntity()
    {
        var adapter = new FakeEntityAdapter<NoteItem>();
        var log = new FakeChangeLogStore();
        var repo = CreateRepository(adapter, log, new AlwaysLocalResolver());

        var id = Guid.NewGuid();
        var local = new NoteItem { Id = id, Title = "local", Priority = 1 };
        await adapter.AddAsync(local);

        var incoming = CreateIncoming(id, "incoming", 2, version: 10, isDeleted: false);

        await repo.ApplyIncomingBatchAsync([incoming]);

        Assert.Equal("local", adapter[id]!.Title);
        Assert.Equal(1, adapter[id]!.Priority);
    }

    [Fact]
    public async Task ApplyIncomingBatchAsync_WhenConflictNeedsManual_DoesNotOverwriteLocalEntity()
    {
        var adapter = new FakeEntityAdapter<NoteItem>();
        var log = new FakeChangeLogStore();
        var pending = new FakePendingConflictStore();
        var repo = CreateRepository(adapter, log, new ManualResolver(), pendingConflictStore: pending);

        var id = Guid.NewGuid();
        var local = new NoteItem { Id = id, Title = "local", Priority = 1 };
        await adapter.AddAsync(local);

        var incoming = CreateIncoming(id, "incoming", 2, version: 2, isDeleted: false);

        await repo.ApplyIncomingBatchAsync([incoming]);

        var current = await adapter.GetByIdAsync(id);
        Assert.NotNull(current);
        Assert.Equal("local", current!.Title);
        Assert.Equal(1, current.Priority);
    }

    [Fact]
    public async Task RestoreAsync_RestoresDeletedEntity()
    {
        var adapter = new FakeEntityAdapter<NoteItem>();
        var log = new FakeChangeLogStore();
        var repo = CreateRepository(adapter, log);

        var item = new NoteItem { Id = Guid.NewGuid(), Title = "alive", Priority = 1 };
        await repo.AddAsync(item);

        await repo.DeleteAsync(item.Id);
        Assert.False(adapter.Contains(item.Id));

        await repo.RestoreAsync(item.Id);

        var restored = await adapter.GetByIdAsync(item.Id);
        Assert.NotNull(restored);
        Assert.Equal("alive", restored!.Title);
        Assert.Equal(1, restored.Priority);
        Assert.Equal(3, log.SavedBatches.Count);
    }

    [Fact]
    public async Task AddAsync_WhenSchemaRegistryHasV2_UsesSchemaVersion2()
    {
        var adapter = new FakeEntityAdapter<NoteItem>();
        var log = new FakeChangeLogStore();
        var schema = new SchemaRegistry();
        schema.Register<NoteItem>(version: 2, typeName: CanonicalTypeName);

        var repo = CreateRepository(adapter, log, schemaManager: schema);

        var item = new NoteItem { Id = Guid.NewGuid(), Title = "schema-v2", Priority = 7 };

        await repo.AddAsync(item);

        var change = Assert.Single(log.SavedBatches[0].Changes);
        Assert.Equal(2, change.SchemaVersion);
        Assert.Equal(CanonicalTypeName, change.TypeName);
    }

    private static SyncRepository<NoteItem> CreateRepository(
        FakeEntityAdapter<NoteItem> adapter,
        FakeChangeLogStore log,
        IConflictResolver<SyncEntity>? resolver = null,
        ISchemaManager? schemaManager = null,
        IPendingConflictStore? pendingConflictStore = null)
    {
        var mapper = new DynamicEntityMapper();

        return new SyncRepository<NoteItem>(
            adapter,
            mapper,
            log,
            resolver,
            logger: null,
            serviceProvider: null,
            schemaManager: schemaManager,
            pendingConflictStore: pendingConflictStore);
    }

    private static SyncEntity CreateIncoming(
        Guid id,
        string title,
        int priority,
        long version,
        bool isDeleted)
        => new()
        {
            Id = id,
            TypeName = CanonicalTypeName,
            SchemaVersion = 1,
            PayloadUtf8 = TestPayloads.Utf8(JsonSerializer.Serialize(new NoteItem
            {
                Id = id,
                Title = title,
                Priority = priority
            })),
            UpdatedAt = DateTime.UtcNow,
            IsDeleted = isDeleted,
            Version = version
        };
}