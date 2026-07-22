using System.Collections.Concurrent;
using System.Reflection;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.ConflictResolution;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Classes;
using SyncFlow.Core.Sync;

namespace SyncFlow.Core.Tests;

public sealed class SyncFlowScenarioTests
{
    private sealed class Note
    {
        public Guid Id { get; set; }
        public string Title { get; set; } = string.Empty;
        public string Content { get; set; } = string.Empty;
        public List<string> Tags { get; set; } = [];
        public long Version { get; set; }
    }

    private sealed class NoteV1
    {
        public string Title { get; set; } = string.Empty;
        public string Content { get; set; } = string.Empty;
    }

    private sealed class NoteV2
    {
        public string Title { get; set; } = string.Empty;
        public string Content { get; set; } = string.Empty;
        public List<string> Tags { get; set; } = [];
    }

    private sealed class Peer
    {
        public required string AgentId { get; init; }
        public required Uri BaseUri { get; init; }
        public required InMemoryEntityAdapter<Note> Adapter { get; init; }
        public required InMemoryChangeLogStore Log { get; init; }
        public required SyncRepository<Note> Repo { get; init; }
        public required IServiceProvider Provider { get; init; }
    }

    private sealed class InMemoryEntityAdapter<T> : IEntityAdapter<T>, IBatchEntityAdapter<T> where T : class, new()
    {
        private readonly ConcurrentDictionary<Guid, T> _items = new();

        public Task<T?> GetByIdAsync(Guid id)
            => Task.FromResult(_items.TryGetValue(id, out var entity) ? entity : null);

        public Task<IEnumerable<T>> GetByIdsAsync(IEnumerable<Guid> ids, CancellationToken ct = default)
            => Task.FromResult(ids.Select(id => _items.TryGetValue(id, out var entity) ? entity : null).OfType<T>());

        public Task<IEnumerable<T>> GetAllAsync()
            => Task.FromResult<IEnumerable<T>>(_items.Values.ToArray());

        public Task AddAsync(T entity)
        {
            _items[GetId(entity)] = entity;
            return Task.CompletedTask;
        }

        public Task UpdateAsync(T entity)
        {
            _items[GetId(entity)] = entity;
            return Task.CompletedTask;
        }

        public Task DeleteAsync(Guid id, bool exists = true, CancellationToken ct = default)
        {
            if (exists)
                _items.TryRemove(id, out _);

            return Task.CompletedTask;
        }

        public Task AddRangeAsync(IEnumerable<T> entities, CancellationToken ct = default)
        {
            foreach (var entity in entities)
                _items[GetId(entity)] = entity;

            return Task.CompletedTask;
        }

        public Task UpdateRangeAsync(IEnumerable<T> entities, CancellationToken ct = default)
        {
            foreach (var entity in entities)
                _items[GetId(entity)] = entity;

            return Task.CompletedTask;
        }

        public Task DeleteAsync(Guid id)
        {
            _items.TryRemove(id, out _);
            return Task.CompletedTask;
        }

        public Task DeleteRangeAsync(IEnumerable<Guid> ids, CancellationToken ct = default)
        {
            foreach (var id in ids)
                _items.TryRemove(id, out _);

            return Task.CompletedTask;
        }

        public Task UpsertAsync(T entity, bool exists, CancellationToken ct = default)
        {
            _items[GetId(entity)] = entity;
            return Task.CompletedTask;
        }

        public Task RestoreAsync(Guid id, byte[] payload, CancellationToken ct = default)
        {
            var entity = JsonSerializer.Deserialize<T>(payload)!;
            SetId(entity, id);
            _items[id] = entity;
            return Task.CompletedTask;
        }

        public Task SaveChangesAsync(CancellationToken ct = default) => Task.CompletedTask;

        public Task<long> GetLastVersionAsync(Guid id)
            => Task.FromResult(GetVersion(id));

        public Task<long> GetVersionAsync(Guid id, CancellationToken ct = default)
            => Task.FromResult(GetVersion(id));

        private long GetVersion(Guid id)
            => _items.TryGetValue(id, out var entity) ? GetLong(entity, "Version") : 0;

        private static Guid GetId(T entity)
        {
            var prop = typeof(T).GetProperty("Id", BindingFlags.Public | BindingFlags.Instance);
            if (prop?.PropertyType != typeof(Guid))
                throw new InvalidOperationException($"{typeof(T).Name} needs Guid Id.");

            return (Guid)(prop.GetValue(entity) ?? Guid.Empty);
        }

        private static void SetId(T entity, Guid id)
        {
            var prop = typeof(T).GetProperty("Id", BindingFlags.Public | BindingFlags.Instance);
            prop?.SetValue(entity, id);
        }

        private static long GetLong(T entity, string name)
        {
            var prop = typeof(T).GetProperty(name, BindingFlags.Public | BindingFlags.Instance);
            return prop?.GetValue(entity) switch
            {
                long v => v,
                int v => v,
                _ => 0
            };
        }
    }

    private sealed class InMemoryPendingConflictStore : IPendingConflictStore
    {
        private readonly ConcurrentDictionary<Guid, ConflictRecord> _items = new();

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
            _items.TryRemove(id, out _);
            return Task.CompletedTask;
        }

        public Task<int> CountAsync(CancellationToken ct = default)
            => Task.FromResult(_items.Count);
    }

    private sealed class InMemoryChangeLogStore : IChangeLogStore
    {
        private readonly List<ChangeBatch> _batches = [];
        private readonly ConcurrentDictionary<string, SyncCursor> _cursors = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<string, ConcurrentDictionary<Guid, byte>> _delivered = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<Guid, byte> _applied = new();

        public Task SaveBatchAsync(ChangeBatch batch, CancellationToken ct = default)
        {
            if (_applied.TryAdd(batch.Id, 0))
                _batches.Add(batch);

            return Task.CompletedTask;
        }

        public Task<IEnumerable<ChangeBatch>> GetChangesSinceAsync(string remoteAgentId, DateTime since, CancellationToken ct = default)
            => GetChangesSinceAsync(remoteAgentId, since, int.MaxValue, ct);

        public Task<IEnumerable<ChangeBatch>> GetChangesSinceAsync(string remoteAgentId, DateTime since, int maxChanges, CancellationToken ct = default)
        {
            var delivered = _delivered.GetOrAdd(Normalize(remoteAgentId), _ => new ConcurrentDictionary<Guid, byte>());
            var result = new List<ChangeBatch>();
            var count = 0;

            foreach (var batch in _batches.Where(b => b.Timestamp > since).OrderBy(b => b.Timestamp))
            {
                if (delivered.ContainsKey(batch.Id))
                    continue;

                if (count >= maxChanges)
                    break;

                result.Add(batch);
                count += batch.Changes.Count;
            }

            return Task.FromResult<IEnumerable<ChangeBatch>>(result);
        }

        public Task<SyncCursor?> GetCursorAsync(string remoteAgentId, CancellationToken ct = default)
            => Task.FromResult(_cursors.TryGetValue(Normalize(remoteAgentId), out var cursor) ? cursor : null);

        public Task SetCursorAsync(string remoteAgentId, SyncCursor cursor, CancellationToken ct = default)
        {
            _cursors[Normalize(remoteAgentId)] = cursor;
            return Task.CompletedTask;
        }

        public Task<bool> HasAppliedAsync(Guid batchId, CancellationToken ct = default)
            => Task.FromResult(_applied.ContainsKey(batchId));

        public Task MarkDeliveredAsync(string remoteAgentId, Guid batchId, CancellationToken ct = default)
        {
            var peer = _delivered.GetOrAdd(Normalize(remoteAgentId), _ => new ConcurrentDictionary<Guid, byte>());
            peer[batchId] = 0;
            return Task.CompletedTask;
        }

        public Task<SyncEntity?> GetLastDeletedStateAsync(Guid entityId, CancellationToken ct = default)
        {
            foreach (var change in _batches
                         .OrderByDescending(b => b.Timestamp)
                         .SelectMany(b => b.Changes.OrderByDescending(c => c.UpdatedAt)))
            {
                if (change.Id == entityId && change.IsDeleted)
                    return Task.FromResult<SyncEntity?>(change);
            }

            return Task.FromResult<SyncEntity?>(null);
        }

        public Task<SyncEntity?> RebuildEntityStateAsync(Guid entityId, DateTime asOfUtc, CancellationToken ct = default)
        {
            var latest = _batches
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
            var removed = _batches.RemoveAll(b => b.Timestamp < olderThan);
            return Task.FromResult(removed);
        }

        private static string Normalize(string remoteAgentId)
            => string.IsNullOrWhiteSpace(remoteAgentId) ? string.Empty : remoteAgentId.Trim();
    }

    private sealed class NeedsManualResolver : IConflictResolver<SyncEntity>
    {
        public (SyncEntity? Result, ConflictResolutionAction Action) Resolve(SyncEntity? local, SyncEntity incoming)
            => (null, ConflictResolutionAction.NeedsManual);
    }

    private sealed class LinkTransport : ISyncTransport
    {
        private readonly Peer _source;
        private readonly Peer _target;

        public LinkTransport(Peer source, Peer target)
        {
            _source = source;
            _target = target;
        }

        public async Task<ChangeBatch?> PullAsync(Uri peerBaseUri, DateTime? since, int? limit = null, CancellationToken ct = default)
        {
            var batches = await _source.Log.GetChangesSinceAsync(
                _target.BaseUri.ToString(),
                since ?? DateTime.MinValue,
                limit ?? int.MaxValue,
                ct);

            var list = batches.SelectMany(b => b.Changes).ToList();

            if (list.Count == 0)
                return null;

            var timestamp = batches.Any() ? batches.Max(b => b.Timestamp) : list.Max(x => x.UpdatedAt);

            return new ChangeBatch
            {
                Id = BatchIdUtils.ComputeDeterministicBatchId(list, timestamp),
                Timestamp = timestamp,
                Changes = list
            };
        }

        public async Task<bool> PushAsync(Uri peerBaseUri, ChangeBatch batch, CancellationToken ct = default)
        {
            if (await _target.Log.HasAppliedAsync(batch.Id, ct))
                return true;

            await _target.Repo.ApplyIncomingBatchAsync(batch.Changes, ct);
            await _target.Log.SaveBatchAsync(batch, ct);
            return true;
        }

        public Task<SchemaDefinition?> GetSchemaAsync(Uri peer, string typeName, int version, CancellationToken ct = default)
            => Task.FromResult<SchemaDefinition?>(null);
    }

    [Fact]
    public async Task Scenario1_Pull_AddsNote_ToB_WithSameIdAndData()
    {
        var a = CreatePeer("A");
        var b = CreatePeer("B");

        var note = NewNote("A", "hello", 1);
        await a.Repo.AddAsync(note);

        var transport = new LinkTransport(a, b);
        var engine = CreateEngine(b, transport);

        var applied = await engine.PullAndApplyAsync(a.BaseUri);

        Assert.Equal(1, applied);
        var restored = await b.Adapter.GetByIdAsync(note.Id);

        Assert.NotNull(restored);
        Assert.Equal(note.Id, restored!.Id);
        Assert.Equal(note.Title, restored.Title);
        Assert.Equal(note.Content, restored.Content);
        Assert.Equal(note.Version, restored.Version);
    }

    [Fact]
    public async Task Scenario2_Push_UpdatesB()
    {
        var a = CreatePeer("A");
        var b = CreatePeer("B");

        var note = NewNote("A", "v1", 1);
        await a.Repo.AddAsync(note);
        await PullOnceAsync(a, b);

        await a.Log.SetCursorAsync($"{b.BaseUri}_push", new SyncCursor { LastSyncTime = DateTime.UtcNow });
        await Task.Delay(15);

        note.Title = "A2";
        note.Content = "v2";
        note.Version = 2;
        await a.Repo.UpdateAsync(note);

        var transport = new LinkTransport(a, b);
        var engine = CreateEngine(a, transport);

        var result = await engine.PushAsync(b.BaseUri);

        Assert.True(result.Success);
        Assert.Equal(1, result.ChangesCount);

        var restored = await b.Adapter.GetByIdAsync(note.Id);
        Assert.NotNull(restored);
        Assert.Equal("A2", restored!.Title);
        Assert.Equal("v2", restored.Content);
    }

    [Fact]
    public async Task Scenario3_DeltaSync_SendsOnly10Changes()
    {
        var a = CreatePeer("A");
        var b = CreatePeer("B");

        var notes = Enumerable.Range(1, 100)
            .Select(i => NewNote($"N{i}", $"C{i}", 1))
            .ToList();

        await a.Repo.AddRangeAsync(notes);
        await PullOnceAsync(a, b);

        await a.Log.SetCursorAsync($"{b.BaseUri}_push", new SyncCursor { LastSyncTime = DateTime.UtcNow });
        await Task.Delay(15);

        foreach (var note in notes.Take(10))
        {
            note.Content += "-changed";
            note.Version = 2;
        }

        await a.Repo.UpdateRangeAsync(notes.Take(10));

        var transport = new LinkTransport(a, b);
        var engine = CreateEngine(a, transport);

        var result = await engine.PushAsync(b.BaseUri);

        Assert.True(result.Success);
        Assert.Equal(10, result.ChangesCount);
    }

    [Fact]
    public async Task Scenario4_Idempotency_IgnoresSameBatchTwice()
    {
        var peer = CreatePeer("A");

        var note = NewNote("A", "x", 1);
        await peer.Repo.AddAsync(note);

        var batch = new ChangeBatch
        {
            Id = Guid.NewGuid(),
            Timestamp = DateTime.UtcNow,
            Changes =
            [
                new SyncEntity
                {
                    Id = note.Id,
                    TypeName = typeof(Note).FullName!,
                    SchemaVersion = 1,
                    PayloadUtf8 = TestPayloads.Utf8(new { note.Id, note.Title, note.Content, note.Version }),
                    UpdatedAt = DateTime.UtcNow,
                    IsDeleted = false,
                    Version = 1
                }
            ]
        };

        var engine = CreateEngine(peer, new NullTransport());

        var first = await engine.ApplyBatchAsync(batch);
        var second = await engine.ApplyBatchAsync(batch);

        Assert.Equal(1, first);
        Assert.Equal(0, second);
        Assert.True(await peer.Log.HasAppliedAsync(batch.Id));
    }

    [Fact]
    public void Scenario5_Lww_WinsByLaterTimestamp()
    {
        var resolver = new LWWConflictResolver<SyncEntity>();
        var t1 = DateTime.UtcNow.AddMinutes(-2);
        var t2 = DateTime.UtcNow.AddMinutes(-1);

        var local = CreateEntity(
            id: Guid.NewGuid(),
            title: "A-title",
            content: "Base",
            version: 2,
            schemaVersion: 1,
            updatedAt: t1);

        var incoming = CreateEntity(
            id: local.Id,
            title: "Base",
            content: "B-content",
            version: 2,
            schemaVersion: 1,
            updatedAt: t2);

        var (result, action) = resolver.Resolve(local, incoming);

        Assert.Equal(ConflictResolutionAction.AcceptIncoming, action);
        Assert.Same(incoming, result);

        var payload = ReadPayload(result!);
        Assert.NotEqual("A-title", payload["Title"]!.GetString());
        Assert.Equal("B-content", payload["Content"]!.GetString());
    }

    [Fact]
    public void Scenario6_DynamicMerge_CombinesFields()
    {
        var migrations = new SchemaMigrationManager();
        migrations.RegisterStep(typeof(Note).FullName!, 1, payload => payload);

        var resolver = new DynamicConflictResolver(migrations);
        var t1 = DateTime.UtcNow.AddMinutes(-2);
        var t2 = DateTime.UtcNow.AddMinutes(-1);

        var local = CreateEntity(
            id: Guid.NewGuid(),
            title: "A-title",
            content: "Base",
            version: 2,
            schemaVersion: 2,
            updatedAt: t1);

        var incoming = new SyncEntity
        {
            Id = local.Id,
            TypeName = typeof(Note).FullName!,
            SchemaVersion = 1,
            PayloadUtf8 = TestPayloads.Utf8(new { Content = "B-content" }),
            UpdatedAt = t2,
            IsDeleted = false,
            Version = 3
        };

        var resolved = resolver.Resolve(local, incoming);

        var payload = ReadPayload(resolved);
        Assert.Equal("A-title", payload["Title"]!.GetString());
        Assert.Equal("B-content", payload["Content"]!.GetString());
    }

    [Fact]
    public async Task Scenario7_ManualConflict_GoesToPendingStore_AndCanBeResolved()
    {
        var pending = new InMemoryPendingConflictStore();
        var a = CreatePeer("A", new NeedsManualResolver(), pending);
        var b = CreatePeer("B");

        var id = Guid.NewGuid();
        var baseNote = new Note { Id = id, Title = "Base", Content = "Base", Version = 1 };

        await a.Repo.AddAsync(baseNote);
        await b.Repo.AddAsync(new Note { Id = id, Title = "Base", Content = "Base", Version = 1 });

        var incoming = CreateEntity(
            id: id,
            title: "Base",
            content: "B-content",
            version: 2,
            schemaVersion: 1,
            updatedAt: DateTime.UtcNow);

        await a.Repo.ApplyIncomingBatchAsync([incoming]);

        Assert.Equal(1, await pending.CountAsync());

        var record = (await pending.GetAllAsync()).Single();
        Assert.Equal(id, record.EntityId);
        Assert.NotNull(record.Local);
        Assert.NotNull(record.Incoming);

        // simulate API resolution: choose incoming version
        var resolved = new Note
        {
            Id = id,
            Title = "Base",
            Content = "B-content",
            Version = 2
        };

        await a.Adapter.UpdateAsync(resolved);
        await b.Adapter.UpdateAsync(resolved);

        var aNote = await a.Adapter.GetByIdAsync(id);
        var bNote = await b.Adapter.GetByIdAsync(id);

        Assert.NotNull(aNote);
        Assert.NotNull(bNote);
        Assert.Equal(resolved.Title, aNote!.Title);
        Assert.Equal(resolved.Content, aNote.Content);
        Assert.Equal(resolved.Version, aNote.Version);
        Assert.Equal(aNote.Title, bNote!.Title);
        Assert.Equal(aNote.Content, bNote.Content);
        Assert.Equal(aNote.Version, bNote.Version);
    }

    [Fact]
    public void Scenario8_DynamicSchema_OptionalTagsAreIgnoredByV1Model()
    {
        var registry = new SchemaRegistry();
        registry.Register<NoteV1>(1, "Note");
        registry.Register<NoteV2>(2, "Note");

        var payloadV2 = new JsonObject
        {
            ["Title"] = "T",
            ["Content"] = "C",
            ["Tags"] = new JsonArray("sync", "v2")
        };

        Assert.True(registry.TryValidate("Note", 2, payloadV2, out var errors));
        Assert.Empty(errors);

        var mapper = new DynamicEntityMapper();
        var entity = new SyncEntity
        {
            Id = Guid.NewGuid(),
            TypeName = "Note",
            SchemaVersion = 2,
            PayloadUtf8 = JsonSerializer.SerializeToUtf8Bytes(payloadV2),
            UpdatedAt = DateTime.UtcNow
        };

        var v1 = mapper.ToModel<NoteV1>(entity);

        Assert.Equal("T", v1.Title);
        Assert.Equal("C", v1.Content);
    }

    [Fact]
    public async Task Scenario9_DeleteThenRestore_IsVisibleOnBothPeers()
    {
        var a = CreatePeer("A");
        var b = CreatePeer("B");

        var note = NewNote("A", "alive", 1);
        await a.Repo.AddAsync(note);

        await PullOnceAsync(a, b);

        await a.Repo.DeleteAsync(note.Id);
        await PullOnceAsync(a, b);

        Assert.Null(await b.Adapter.GetByIdAsync(note.Id));

        await Task.Delay(15);
        await a.Repo.RestoreAsync(note.Id);
        await PullOnceAsync(a, b);

        var restored = await b.Adapter.GetByIdAsync(note.Id);

        Assert.NotNull(restored);
        Assert.Equal(note.Id, restored!.Id);
        Assert.Equal(note.Title, restored.Title);
        Assert.Equal(note.Content, restored.Content);
    }

    private static Peer CreatePeer(string agentId, IConflictResolver<SyncEntity>? resolver = null, IPendingConflictStore? pending = null)
    {
        var adapter = new InMemoryEntityAdapter<Note>();
        var log = new InMemoryChangeLogStore();

        var repo = new SyncRepository<Note>(
            adapter,
            new DynamicEntityMapper(),
            log,
            resolver,
            logger: null,
            serviceProvider: null,
            schemaManager: null,
            pendingConflictStore: pending);

        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["SyncFlow:AgentId"] = agentId,
                ["SyncFlow:PullLimit"] = "1000",
                ["SyncFlow:PushBatchSize"] = "1000"
            })
            .Build();

        var services = new ServiceCollection();
        services.AddSingleton<IConfiguration>(config);
        services.AddSingleton<ISyncCommandRepository<Note>>(repo);
        services.AddSingleton(repo);

        var provider = services.BuildServiceProvider();

        return new Peer
        {
            AgentId = agentId,
            BaseUri = new Uri($"http://{agentId.ToLowerInvariant()}:8080"),
            Adapter = adapter,
            Log = log,
            Repo = repo,
            Provider = provider
        };
    }

    private static SyncEngine CreateEngine(Peer peer, ISyncTransport transport)
        => new(peer.Log, transport, peer.AgentId, peer.Provider);

    private static async Task PullOnceAsync(Peer source, Peer target)
    {
        var transport = new LinkTransport(source, target);
        var engine = CreateEngine(target, transport);
        await engine.PullAndApplyAsync(source.BaseUri);
    }

    private static Note NewNote(string title, string content, long version)
        => new()
        {
            Id = Guid.NewGuid(),
            Title = title,
            Content = content,
            Version = version
        };

    private static SyncEntity CreateEntity(Guid id, string title, string content, long version, int schemaVersion, DateTime updatedAt)
        => new()
        {
            Id = id,
            TypeName = typeof(Note).FullName!,
            SchemaVersion = schemaVersion,
            PayloadUtf8 = TestPayloads.Utf8(new
            {
                Id = id,
                Title = title,
                Content = content,
                Version = version
            }),
            UpdatedAt = updatedAt,
            IsDeleted = false,
            Version = version
        };

    private static Dictionary<string, JsonElement> ReadPayload(SyncEntity entity)
        => JsonSerializer.Deserialize<Dictionary<string, JsonElement>>(entity.PayloadUtf8)!;

    private sealed class NullTransport : ISyncTransport
    {
        public Task<ChangeBatch?> PullAsync(Uri peerBaseUri, DateTime? since, int? limit = null, CancellationToken ct = default)
            => Task.FromResult<ChangeBatch?>(null);

        public Task<bool> PushAsync(Uri peerBaseUri, ChangeBatch batch, CancellationToken ct = default)
            => Task.FromResult(true);

        public Task<SchemaDefinition?> GetSchemaAsync(Uri peer, string typeName, int version, CancellationToken ct = default)
            => Task.FromResult<SchemaDefinition?>(null);
    }
}