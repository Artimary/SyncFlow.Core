using System.Collections.Concurrent;
using System.Text.Json;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.ChangeTracking;
using SyncFlow.Core.ConflictResolution;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Classes;
using SyncFlow.Core.SchemaManagement.Interfaces;

namespace SyncFlow.Core.Sync;

public sealed class ServerlessSyncFunctionPrototype
{
    private readonly ServerlessSync _sync;

    public ServerlessSyncFunctionPrototype(ISchemaManager schemaManager)
    {
        var migrations = new SchemaMigrationManager();
        var resolver = new DynamicConflictResolver(migrations);
        var incomingLog = new IncomingLog();
        var mainStore = new InMemorySyncEntityAdapter();

        _sync = new ServerlessSync(schemaManager, resolver, incomingLog, mainStore);
    }

    public string HandleJson(string requestJson)
    {
        var request = JsonSerializer.Deserialize<ServerlessSyncFunctionRequest>(requestJson)
                      ?? throw new InvalidOperationException("Invalid request JSON");

        _sync.HandleIncomingAsync(request.IncomingDelta, request.Mode).GetAwaiter().GetResult();

        var response = new ServerlessSyncFunctionResponse(
            AppliedCount: request.IncomingDelta.Count,
            PendingConflicts: _sync.GetPendingConflicts());

        return JsonSerializer.Serialize(response);
    }

    public sealed record ServerlessSyncFunctionRequest(
        IReadOnlyList<SyncEntity> IncomingDelta,
        ConflictMode Mode = ConflictMode.Auto);

    public sealed record ServerlessSyncFunctionResponse(
        int AppliedCount,
        IReadOnlyList<PendingConflictDto> PendingConflicts);

    private sealed class InMemorySyncEntityAdapter : IEntityAdapter<SyncEntity>
{
    private readonly ConcurrentDictionary<Guid, SyncEntity> _store = new();

    public Task<SyncEntity?> GetByIdAsync(Guid id)
        => Task.FromResult(_store.TryGetValue(id, out var e) ? e : null);

    public Task AddAsync(SyncEntity entity)
    {
        _store[entity.Id] = entity;
        return Task.CompletedTask;
    }

    public Task UpdateAsync(SyncEntity entity)
    {
        _store[entity.Id] = entity;
        return Task.CompletedTask;
    }

    public Task DeleteAsync(Guid id)
    {
        _store.TryRemove(id, out _);
        return Task.CompletedTask;
    }

    public Task<IEnumerable<SyncEntity>> GetAllAsync()
        => Task.FromResult(_store.Values.AsEnumerable());

    public Task<long> GetLastVersionAsync(Guid id)
    {
        if (_store.TryGetValue(id, out var e))
            return Task.FromResult((long)e.SchemaVersion);

        return Task.FromResult(0L);
    }
}
}