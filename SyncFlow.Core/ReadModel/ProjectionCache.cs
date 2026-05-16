using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Extensions.Logging;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.ReadModel;

public sealed class ProjectionCache<T> : IProjectionCache, IAsyncDisposable where T : class, new()
{
    private readonly ConcurrentDictionary<Guid, T> _cache = new();
    private readonly IEntityAdapter<T> _adapter;
    private readonly IChangeLogStore _changeLog;
    private readonly ILogger<ProjectionCache<T>>? _logger;

    private readonly SemaphoreSlim _syncGate = new(1, 1);
    private readonly SemaphoreSlim _initGate = new(1, 1);

    private DateTime _lastSyncTime = DateTime.MinValue;
    private bool _initialized;

    public bool IsInitialized => _initialized;

    public ProjectionCache(
        IEntityAdapter<T> adapter,
        IChangeLogStore changeLog,
        ILogger<ProjectionCache<T>>? logger = null)
    {
        _adapter = adapter;
        _changeLog = changeLog;
        _logger = logger;

        ProjectionCacheRegistry.Register(this);
    }

    public async Task InitializeAsync(CancellationToken ct = default)
    {
        if (_initialized)
            return;

        await _initGate.WaitAsync(ct);
        try
        {
            if (_initialized)
                return;

            _logger?.LogInformation("ProjectionCache<{Type}>: Initializing from adapter...", typeof(T).Name);

            var all = await _adapter.GetAllAsync();
            foreach (var item in all)
            {
                var id = GetIdFromEntity(item);
                if (id != Guid.Empty)
                    _cache[id] = item;
            }

            _lastSyncTime = DateTime.UtcNow;
            _initialized = true;

            _logger?.LogInformation("ProjectionCache<{Type}>: Initialized with {Count} items", typeof(T).Name, _cache.Count);
        }
        finally
        {
            _initGate.Release();
        }
    }

    public Task<T?> GetByIdAsync(Guid id, CancellationToken ct = default)
        => Task.FromResult(_cache.TryGetValue(id, out var item) ? item : null);

    public Task<IEnumerable<T>> GetAllAsync(CancellationToken ct = default)
        => Task.FromResult<IEnumerable<T>>(_cache.Values.ToList());

    public IQueryable<T> AsQueryable()
        => _cache.Values.AsQueryable();

    public async Task SyncFromChangeLogAsync(string agentId, CancellationToken ct = default)
    {
        if (!_initialized)
            await InitializeAsync(ct);

        await _syncGate.WaitAsync(ct);
        try
        {
            var changes = await _changeLog.GetChangesSinceAsync(agentId, _lastSyncTime, ct);

            if (changes is null)
                return;

            foreach (var batch in changes.OrderBy(b => b.Timestamp))
            {
                foreach (var change in batch.Changes)
                {
                    if (change.IsDeleted)
                    {
                        _cache.TryRemove(change.Id, out _);
                        continue;
                    }

                    try
                    {
                        var json = JsonNode.Parse(change.PayloadUtf8) as JsonObject ?? new JsonObject();
                        var model = JsonSerializer.Deserialize<T>(json.ToJsonString()) ?? new T();
                        SetIdOnEntity(model, change.Id);
                        _cache[change.Id] = model;
                    }
                    catch (Exception ex)
                    {
                        _logger?.LogWarning(ex, "ProjectionCache<{Type}>: Failed to apply change {Id}", typeof(T).Name, change.Id);
                    }
                }

                _lastSyncTime = batch.Timestamp;
            }
        }
        finally
        {
            _syncGate.Release();
        }
    }

    public async Task RebuildAsync(CancellationToken ct = default)
    {
        _cache.Clear();
        _initialized = false;
        _lastSyncTime = DateTime.MinValue;

        await InitializeAsync(ct);
        await SyncFromChangeLogAsync(string.Empty, ct);
    }

    private Guid GetIdFromEntity(T item)
    {
        var idProp = typeof(T).GetProperty("Id", System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.Instance);
        return idProp?.PropertyType == typeof(Guid) ? (Guid)(idProp.GetValue(item) ?? Guid.Empty) : Guid.Empty;
    }

    private void SetIdOnEntity(T item, Guid id)
    {
        var idProp = typeof(T).GetProperty("Id", System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.Instance);
        if (idProp?.PropertyType == typeof(Guid) && idProp.CanWrite)
            idProp.SetValue(item, id);
    }

    public ValueTask DisposeAsync()
    {
        _syncGate.Dispose();
        _initGate.Dispose();
        return ValueTask.CompletedTask;
    }
}