using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.ConflictResolution;
using SyncFlow.Core.Models;
using SyncFlow.Core.Providers;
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

    private sealed class FakeEntityAdapter<T> : IEntityAdapter<T> where T : class
    {
        private readonly Dictionary<Guid, T> _items = new();

        public Task<T?> GetByIdAsync(Guid id)
            => Task.FromResult(_items.TryGetValue(id, out var entity) ? entity : null);

        public Task<IEnumerable<T>> GetAllAsync()
            => Task.FromResult(_items.Values.AsEnumerable());

        public Task AddAsync(T entity)
        {
            var id = GetId(entity);
            _items[id] = entity;
            return Task.CompletedTask;
        }

        public Task UpdateAsync(T entity)
        {
            var id = GetId(entity);
            _items[id] = entity;
            return Task.CompletedTask;
        }

        public Task DeleteAsync(Guid id)
        {
            _items.Remove(id);
            return Task.CompletedTask;
        }

        /// <summary>
        /// Upsert: insert если не существует, update если существует.
        /// </summary>
        public Task UpsertAsync(T entity, bool exists, CancellationToken ct = default)
        {
            var id = GetId(entity);
            _items[id] = entity;
            return Task.CompletedTask;
        }

        /// <summary>
        /// Удалить сущность, зная её существование заранее.
        /// </summary>
        public Task DeleteAsync(Guid id, bool exists, CancellationToken ct = default)
        {
            if (exists)
                _items.Remove(id);
            return Task.CompletedTask;
        }

        public Task<long> GetLastVersionAsync(Guid id)
            => Task.FromResult(0L);

        public bool Contains(Guid id) => _items.ContainsKey(id);

        public T? this[Guid id] => _items.TryGetValue(id, out var entity) ? entity : null;

        private static Guid GetId(T entity)
        {
            var prop = typeof(T).GetProperty("Id");
            if (prop?.PropertyType != typeof(Guid))
                throw new InvalidOperationException($"{typeof(T).Name} must have a Guid Id property.");

            return (Guid)(prop.GetValue(entity) ?? throw new InvalidOperationException("Id is null."));
        }
    }

    private sealed class FakeChangeLogStore : IChangeLogStore
    {
        public List<ChangeBatch> SavedBatches { get; } = new();

        public Task SaveBatchAsync(ChangeBatch batch, CancellationToken ct = default)
        {
            SavedBatches.Add(batch);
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

        public Task MarkDeliveredAsync(string remoteAgentId, Guid batchId, CancellationToken ct = default)
            => Task.CompletedTask;
    }

    private sealed class AlwaysIncomingResolver : IConflictResolver<SyncEntity>
    {
        public SyncEntity Resolve(SyncEntity? local, SyncEntity incoming) => incoming;
    }

    private sealed class AlwaysLocalResolver : IConflictResolver<SyncEntity>
    {
        public SyncEntity Resolve(SyncEntity? local, SyncEntity incoming) => local ?? incoming;
    }

    [Fact]
    public async Task AddAsync_WritesBatchToLog_AndUsesCanonicalTypeName()
    {
        var adapter = new FakeEntityAdapter<NoteItem>();
        var log = new FakeChangeLogStore();
        var repo = CreateRepository(adapter, log);

        var item = new NoteItem { Id = Guid.NewGuid(), Title = "A", Priority = 1 };

        await repo.AddAsync(item);

        Assert.Single(log.SavedBatches);
        var batch = log.SavedBatches[0];
        Assert.Single(batch.Changes);
        Assert.Equal(CanonicalTypeName, batch.Changes[0].TypeName);
        Assert.Equal(item.Id, batch.Changes[0].Id);
        Assert.False(batch.Changes[0].IsDeleted);
        Assert.True(adapter.Contains(item.Id));
    }

    [Fact]
    public async Task UpdateAsync_WritesBatchToLog_AndUsesCanonicalTypeName()
    {
        var adapter = new FakeEntityAdapter<NoteItem>();
        var log = new FakeChangeLogStore();
        var repo = CreateRepository(adapter, log);

        var item = new NoteItem { Id = Guid.NewGuid(), Title = "B", Priority = 2 };
        await adapter.AddAsync(item);

        item.Title = "B2";
        await repo.UpdateAsync(item);

        Assert.Single(log.SavedBatches);
        Assert.Equal(CanonicalTypeName, log.SavedBatches[0].Changes[0].TypeName);
        Assert.Equal("B2", adapter[item.Id]!.Title);
        Assert.False(log.SavedBatches[0].Changes[0].IsDeleted);
    }

    [Fact]
    public async Task DeleteAsync_WritesDeletedBatch_AndUsesCanonicalTypeName()
    {
        var adapter = new FakeEntityAdapter<NoteItem>();
        var log = new FakeChangeLogStore();
        var repo = CreateRepository(adapter, log);

        var item = new NoteItem { Id = Guid.NewGuid(), Title = "C", Priority = 3 };
        await adapter.AddAsync(item);

        await repo.DeleteAsync(item.Id);

        Assert.Single(log.SavedBatches);
        Assert.Equal(CanonicalTypeName, log.SavedBatches[0].Changes[0].TypeName);
        Assert.True(log.SavedBatches[0].Changes[0].IsDeleted);
        Assert.False(adapter.Contains(item.Id));
    }

    [Fact]
    public async Task GetAllAsync_ReturnsData()
    {
        var adapter = new FakeEntityAdapter<NoteItem>();
        var log = new FakeChangeLogStore();

        var readRepo = new SyncReadRepository<NoteItem>(adapter);

        var a = new NoteItem { Id = Guid.NewGuid(), Title = "A", Priority = 1 };
        var b = new NoteItem { Id = Guid.NewGuid(), Title = "B", Priority = 2 };

        await adapter.AddAsync(a);
        await adapter.AddAsync(b);

        var all = await readRepo.GetAllAsync();

        Assert.Equal(2, all.Count());
        Assert.Contains(all, x => x.Title == "A");
        Assert.Contains(all, x => x.Title == "B");
    }

    [Fact]
    public async Task ApplyIncomingAsync_InsertsUpdatesAndDeletesEntity()
    {
        var adapter = new FakeEntityAdapter<NoteItem>();
        var log = new FakeChangeLogStore();
        var repo = CreateRepository(adapter, log);

        var id = Guid.NewGuid();

        var incomingInsert = new SyncEntity
        {
            Id = id,
            TypeName = typeof(NoteItem).AssemblyQualifiedName!,
            SchemaVersion = 1,
            PayloadUtf8 = TestPayloads.Utf8(JsonSerializer.Serialize(new NoteItem { Id = id, Title = "v1", Priority = 1 })),
            UpdatedAt = DateTime.UtcNow
        };

        await repo.ApplyIncomingAsync(incomingInsert);

        Assert.NotNull(adapter[id]);
        Assert.Equal("v1", adapter[id]!.Title);

        var incomingUpdate = incomingInsert with
        {
            PayloadUtf8 = TestPayloads.Utf8(JsonSerializer.Serialize(new NoteItem { Id = id, Title = "v2", Priority = 2 }))
        };

        await repo.ApplyIncomingAsync(incomingUpdate);

        Assert.NotNull(adapter[id]);
        Assert.Equal("v2", adapter[id]!.Title);

        var incomingDelete = incomingInsert with { IsDeleted = true };
        await repo.ApplyIncomingAsync(incomingDelete);

        Assert.Null(adapter[id]);
        Assert.Empty(log.SavedBatches);
    }

    [Fact]
    public async Task ApplyIncomingAsync_WhenConflictResolverChoosesIncoming_OverwritesLocalEntity()
    {
        var adapter = new FakeEntityAdapter<NoteItem>();
        var log = new FakeChangeLogStore();
        var repo = CreateRepository(adapter, log, new AlwaysIncomingResolver());

        var id = Guid.NewGuid();
        var local = new NoteItem { Id = id, Title = "local", Priority = 1 };
        await adapter.AddAsync(local);

        var incoming = new SyncEntity
        {
            Id = id,
            TypeName = typeof(NoteItem).AssemblyQualifiedName!,
            SchemaVersion = 1,
            PayloadUtf8 = TestPayloads.Utf8(JsonSerializer.Serialize(new NoteItem { Id = id, Title = "incoming", Priority = 2 })),
            UpdatedAt = DateTime.UtcNow
        };

        await repo.ApplyIncomingAsync(incoming);

        Assert.Equal("incoming", adapter[id]!.Title);
        Assert.Equal(2, adapter[id]!.Priority);
    }

    [Fact]
    public async Task ApplyIncomingAsync_WhenConflictResolverChoosesLocal_KeepsLocalEntity()
    {
        var adapter = new FakeEntityAdapter<NoteItem>();
        var log = new FakeChangeLogStore();
        var repo = CreateRepository(adapter, log, new AlwaysLocalResolver());

        var id = Guid.NewGuid();
        var local = new NoteItem { Id = id, Title = "local", Priority = 1 };
        await adapter.AddAsync(local);

        var incoming = new SyncEntity
        {
            Id = id,
            TypeName = typeof(NoteItem).AssemblyQualifiedName!,
            SchemaVersion = 1,
            PayloadUtf8 = TestPayloads.Utf8(JsonSerializer.Serialize(new NoteItem { Id = id, Title = "incoming", Priority = 2 })),
            UpdatedAt = DateTime.UtcNow
        };

        await repo.ApplyIncomingAsync(incoming);

        Assert.Equal("local", adapter[id]!.Title);
        Assert.Equal(1, adapter[id]!.Priority);
    }

    [Fact]
    public async Task AddAsync_WhenSchemaRegistryHasV2_WritesBatchWithSchemaVersion2_AndCanonicalTypeName()
    {
        var adapter = new FakeEntityAdapter<NoteItem>();
        var log = new FakeChangeLogStore();

        var schema = new SchemaRegistry();
        schema.Register<NoteItem>(version: 2, typeName: CanonicalTypeName);

        var repo = CreateRepository(adapter, log, schemaManager: schema);

        var item = new NoteItem { Id = Guid.NewGuid(), Title = "schema-v2", Priority = 7 };

        await repo.AddAsync(item);

        Assert.Single(log.SavedBatches);
        var change = Assert.Single(log.SavedBatches[0].Changes);
        Assert.Equal(2, change.SchemaVersion);
        Assert.Equal(CanonicalTypeName, change.TypeName);
    }

    [Fact]
    public async Task ApplyIncomingAsync_WhenIncomingTypeIsCanonical_UsesCorrectSchemaVersion()
    {
        var adapter = new FakeEntityAdapter<NoteItem>();
        var log = new FakeChangeLogStore();
        var id = Guid.NewGuid();

        await adapter.AddAsync(new NoteItem { Id = id, Title = "local", Priority = 1 });

        var schema = new SchemaRegistry();
        schema.Register<NoteItem>(version: 2, typeName: CanonicalTypeName);

        var repo = CreateRepository(
            adapter,
            log,
            resolver: new AlwaysIncomingResolver(),
            schemaManager: schema);

        var incoming = new SyncEntity
        {
            Id = id,
            TypeName = CanonicalTypeName,
            SchemaVersion = 1,
            PayloadUtf8 = TestPayloads.Utf8(JsonSerializer.Serialize(new { Id = id, Title = "incoming" })),
            UpdatedAt = DateTime.UtcNow
        };

        await repo.ApplyIncomingAsync(incoming);

        Assert.NotNull(adapter[id]);
        Assert.Equal("incoming", adapter[id]!.Title);
    }

    private static SyncRepository<NoteItem> CreateRepository(
        FakeEntityAdapter<NoteItem> adapter,
        FakeChangeLogStore log,
        IConflictResolver<SyncEntity>? resolver = null,
        IServiceProvider? serviceProvider = null,
        ISchemaManager? schemaManager = null)
    {
        var mapper = new DynamicEntityMapper();
        return new SyncRepository<NoteItem>(
            adapter,
            mapper,
            log,
            resolver,
            logger: null,
            serviceProvider: serviceProvider,
            schemaManager: schemaManager);
    }
}