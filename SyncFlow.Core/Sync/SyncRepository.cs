using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.ConflictResolution;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Classes;
using SyncFlow.Core.SchemaManagement.Interfaces;

namespace SyncFlow.Core.Sync;

public sealed class SyncRepository<T> : ISyncCommandRepository<T> where T : class
{
    private readonly IEntityAdapter<T> _adapter;
    private readonly IBatchEntityAdapter<T>? _batchAdapter;
    private readonly IDynamicEntityMapper _mapper;
    private readonly IChangeLogStore _changeLogStore;
    private readonly IConflictResolver<SyncEntity>? _conflictResolver;
    private readonly ILogger<SyncRepository<T>>? _logger;
    private readonly IServiceProvider? _serviceProvider;
    private readonly ISchemaManager? _schemaManager;
    private readonly IPendingConflictStore? _pendingConflictStore;

    private static readonly ConcurrentDictionary<Type, PropertyInfo?> IdPropertyCache = new();

    public SyncRepository(
        IEntityAdapter<T> adapter,
        IDynamicEntityMapper mapper,
        IChangeLogStore changeLogStore,
        IConflictResolver<SyncEntity>? conflictResolver = null,
        ILogger<SyncRepository<T>>? logger = null,
        IServiceProvider? serviceProvider = null,
        ISchemaManager? schemaManager = null,
        IPendingConflictStore? pendingConflictStore = null)
    {
        _adapter = adapter;
        _batchAdapter = adapter as IBatchEntityAdapter<T>;
        _mapper = mapper;
        _changeLogStore = changeLogStore;
        _conflictResolver = conflictResolver;
        _logger = logger;
        _serviceProvider = serviceProvider;
        _schemaManager = schemaManager;
        _pendingConflictStore = pendingConflictStore;
    }

    // ========== Single entity commands (unchanged) ==========

    public async Task AddAsync(T entity, CancellationToken ct = default)
    {
        var syncEntity = ToSyncEntity(entity, DateTime.UtcNow, version: 1);

        syncEntity = syncEntity with { Version = 1 };

        await SaveChangeBatchAsync(new[] { syncEntity }, ct);

        try
        {
            await _adapter.AddAsync(entity);
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(ex, "Failed to persist added entity {Id} to DB.", syncEntity.Id);
            throw;
        }
    }

    public async Task AddRangeAsync(IEnumerable<T> entities, CancellationToken ct = default)
    {
        var entityList = entities?.ToList() ?? throw new ArgumentNullException(nameof(entities));
        if (entityList.Count == 0) return;

        var timestamp = DateTime.UtcNow;
        var syncEntities = entityList.Select(e => ToSyncEntity(e, timestamp, version: 1)).ToList();

        await SaveChangeBatchAsync(syncEntities, ct);

        try
        {
            if (_batchAdapter is not null)
                await _batchAdapter.AddRangeAsync(entityList, ct);
            else
                foreach (var e in entityList) await _adapter.AddAsync(e);
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(ex, "Failed to persist add-range batch to DB.");
            throw;
        }
    }

    public async Task UpdateAsync(T entity, CancellationToken ct = default)
    {
        var timestamp = DateTime.UtcNow;

        // determine new version = current + 1 (best-effort)
        var id = GetIdFromEntity(entity);
        long newVersion = 1;
        try
        {
            var current = await _adapter.GetLastVersionAsync(id);
            newVersion = current + 1;
        }
        catch
        {
            newVersion = 1;
        }


        var syncEntity = ToSyncEntity(entity, DateTime.UtcNow, newVersion);
        await SaveChangeBatchAsync(new[] { syncEntity }, ct);

        try
        {
            await _adapter.UpdateAsync(entity);
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(ex, "Failed to persist updated entity {Id} to DB.", syncEntity.Id);
            throw;
        }
    }

    public async Task UpdateRangeAsync(IEnumerable<T> entities, CancellationToken ct = default)
    {
        var entityList = entities?.ToList() ?? throw new ArgumentNullException(nameof(entities));
        if (entityList.Count == 0) return;

        var timestamp = DateTime.UtcNow;
        var syncEntities = new List<SyncEntity>(entityList.Count);
        foreach (var entity in entityList)        {
            var id = GetIdFromEntity(entity);
            long newVersion = 1;
            try
            {
                var current = await _adapter.GetLastVersionAsync(id);
                newVersion = current + 1;
            }
            catch
            {
                newVersion = 1;
            }
            syncEntities.Add(ToSyncEntity(entity, timestamp, newVersion));
        }

        await SaveChangeBatchAsync(syncEntities, ct);

        try
        {
            if (_batchAdapter is not null)
                await _batchAdapter.UpdateRangeAsync(entityList, ct);
            else
                foreach (var e in entityList) await _adapter.UpdateAsync(e);
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(ex, "Failed to persist update-range batch to DB.");
            throw;
        }
    }

    public async Task DeleteAsync(Guid id, CancellationToken ct = default)
    {
        var existing = await _adapter.GetByIdAsync(id);
        var timestamp = DateTime.UtcNow;

        long newVersion = 1;
        try
        {
            var current = await _adapter.GetLastVersionAsync(id);
            newVersion = current + 1;
        }
        catch
        {
            newVersion = 1;
        }

        var syncEntity = existing is not null
            ? ToSyncEntity(existing, timestamp, newVersion)
            : new SyncEntity
            {
                Id = id,
                TypeName = GetPreferredTypeName(),
                SchemaVersion = _schemaManager?.GetLatestVersion(GetPreferredTypeName()) ?? 1,
                UpdatedAt = timestamp,
                IsDeleted = true,
                PayloadUtf8 = Array.Empty<byte>(),
                Version = newVersion
            };

        syncEntity = syncEntity with { IsDeleted = true, UpdatedAt = timestamp };

        await SaveChangeBatchAsync(new[] { syncEntity }, ct);

        try
        {
            await _adapter.DeleteAsync(id, exists: existing is not null, ct);
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(ex, "Failed to delete entity {Id} from DB.", id);
            throw;
        }
    }

    public async Task DeleteRangeAsync(IEnumerable<Guid> ids, CancellationToken ct = default)
    {
        var idList = ids?.Distinct().ToList() ?? throw new ArgumentNullException(nameof(ids));
        if (idList.Count == 0) return;

        var timestamp = DateTime.UtcNow;
        var typeName = GetPreferredTypeName();
        var latestVersion = _schemaManager?.GetLatestVersion(typeName) ?? 1;

        var syncEntities = new List<SyncEntity>(idList.Count);
        foreach (var id in idList)
        {
            long newVersion = 1;
            try
            {
                var current = await _adapter.GetLastVersionAsync(id);
                newVersion = current + 1;
            }
            catch
            {
                newVersion = 1;
            }
            var existing = await _adapter.GetByIdAsync(id);
            var entity = existing is not null
                ? ToSyncEntity(existing, timestamp, newVersion)
                : new SyncEntity
                {
                    Id = id,
                    TypeName = typeName,
                    SchemaVersion = latestVersion,
                    UpdatedAt = timestamp,
                    IsDeleted = true,
                    PayloadUtf8 = Array.Empty<byte>(),
                    Version = newVersion
                };

            syncEntities.Add(entity with { IsDeleted = true, UpdatedAt = timestamp });
        }

        await SaveChangeBatchAsync(syncEntities, ct);

        try
        {
            if (_batchAdapter is not null)
                await _batchAdapter.DeleteRangeAsync(idList, ct);
            else
                foreach (var id in idList) await _adapter.DeleteAsync(id);
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(ex, "Failed to persist delete-range batch to DB.");
            throw;
        }
    }

    // ========== Incoming batch processing (optimized) ==========

    /// <summary>
    /// Применяет пачку входящих сущностей (синхронизация) с пакетным чтением и массовым обновлением.
    /// </summary>
    public async Task ApplyIncomingBatchAsync(IEnumerable<SyncEntity> incoming, CancellationToken ct = default)
    {
        var list = incoming?.ToList() ?? throw new ArgumentNullException(nameof(incoming));
        if (list.Count == 0) return;

        // dedupe incoming by Id: choose the most relevant incoming per id (highest Version, then newest UpdatedAt)
        var deduped = list
            .GroupBy(e => e.Id)
            .Select(g => g.OrderByDescending(e => e.Version).ThenByDescending(e => e.UpdatedAt).First())
            .ToList();

        var ids = deduped.Select(e => e.Id).Distinct().ToList();
        var existingMap = await GetExistingEntitiesByIdsAsync(ids, ct);

        var toInsert = new List<T>();
        var toUpdate = new List<T>();
        var toDelete = new List<Guid>();

        var targetVersion = await GetTargetVersionAsync(deduped[0].TypeName, ct);

        foreach (var incomingEntity in deduped)
        {
            var existingModel = existingMap.GetValueOrDefault(incomingEntity.Id);

            // Schema migration
            var (payload, finalSchemaVersion) = await MigratePayloadIfNeeded(incomingEntity, targetVersion, ct);
            var processedIncoming = incomingEntity with
            {
                PayloadUtf8 = payload,
                SchemaVersion = finalSchemaVersion,
                Version = incomingEntity.Version <= 0 ? 1 : incomingEntity.Version
            };

            if (existingModel is null)
            {
                if (processedIncoming.IsDeleted) continue;

                var newModel = JsonSerializer.Deserialize<T>(processedIncoming.PayloadUtf8)!;
                SetIdIfNeeded(newModel, processedIncoming.Id);
                toInsert.Add(newModel);
                continue;
            }

            // Existing entity: get local version from adapter (best-effort)
            long localVersion = 0;
            try { localVersion = await _adapter.GetVersionAsync(incomingEntity.Id, ct); } catch { localVersion = 0; }

            var localEntity = ToSyncEntity(existingModel, processedIncoming.UpdatedAt, localVersion);

            var resolver = _conflictResolver ?? new LWWConflictResolver<SyncEntity>();
            var (winner, action) = resolver.Resolve(localEntity, processedIncoming);

            if (action == ConflictResolutionAction.NeedsManual)
            {
                var conflict = new ConflictRecord
                {
                    EntityId = incomingEntity.Id,
                    TypeName = incomingEntity.TypeName,
                    Local = localEntity,
                    Incoming = processedIncoming,
                    CreatedAt = DateTime.UtcNow,
                    IsResolved = false
                };

                try
                {
                    if (_pendingConflictStore is not null)
                        await _pendingConflictStore.AddAsync(conflict, ct);
                    else
                        _logger?.LogWarning("Conflict needs manual resolution but no IPendingConflictStore registered. EntityId={Id}", incomingEntity.Id);
                }
                catch (Exception ex)
                {
                    _logger?.LogError(ex, "Failed to save pending conflict for EntityId={Id}", incomingEntity.Id);
                }

                // do not apply this change
                continue;
            }

            if (winner is null)
                continue;

            // ensure winner.Version reflects latest known
            var resolvedVersion = Math.Max(localEntity.Version, processedIncoming.Version);
            winner = winner with { Version = resolvedVersion };

            if (winner.IsDeleted)
            {
                if (!toDelete.Contains(winner.Id)) toDelete.Add(winner.Id);
                continue;
            }

            var updatedModel = JsonSerializer.Deserialize<T>(winner.PayloadUtf8)!;
            SetIdIfNeeded(updatedModel, winner.Id);
            if (!toUpdate.Any(x => GetIdFromEntity(x) == winner.Id))
                toUpdate.Add(updatedModel);
        }

        if (_batchAdapter is not null)
        {
            if (toInsert.Count > 0)
                await _batchAdapter.AddRangeAsync(toInsert, ct);
            if (toUpdate.Count > 0)
                await _batchAdapter.UpdateRangeAsync(toUpdate, ct);
            if (toDelete.Count > 0)
                await _batchAdapter.DeleteRangeAsync(toDelete, ct);
            if (toInsert.Count + toUpdate.Count + toDelete.Count > 0)
                await _batchAdapter.SaveChangesAsync(ct);
        }
        else
        {
            foreach (var model in toInsert) await _adapter.AddAsync(model);
            foreach (var model in toUpdate) await _adapter.UpdateAsync(model);
            foreach (var id in toDelete) await _adapter.DeleteAsync(id, exists: true, ct);
        }
    }

    // ========== Вспомогательные методы ==========

    private async Task<Dictionary<Guid, T>> GetExistingEntitiesByIdsAsync(IEnumerable<Guid> ids, CancellationToken ct)
    {
        var result = new Dictionary<Guid, T>();
        var idList = ids.Distinct().ToList();
        
        if (idList.Count == 0)
            return result;

        try
        {
            // Try batch read if available
            var existing = await _adapter.GetByIdsAsync(idList, ct);
            foreach (var entity in existing)
            {
                var id = GetIdFromEntity(entity);
                if (id != Guid.Empty)
                    result[id] = entity;
            }
        }
        catch
        {
            // Fallback – read one by one
            foreach (var id in idList)
            {
                var entity = await _adapter.GetByIdAsync(id);
                if (entity is not null)
                    result[id] = entity;
            }
        }

        return result;
    }

    public async Task RestoreAsync(Guid id, CancellationToken ct = default)
    {
        var deletedState = await _changeLogStore.GetLastDeletedStateAsync(id, ct);
        if (deletedState is null)
            throw new InvalidOperationException($"Deleted state for entity {id} was not found.");

        var timestamp = DateTime.UtcNow;

        long newVersion;
        try
        {
            newVersion = (await _adapter.GetLastVersionAsync(id)) + 1;
        }
        catch
        {
            newVersion = deletedState.Version > 0 ? deletedState.Version + 1 : 1;
        }

        var restoredEntity = deletedState with
        {
            IsDeleted = false,
            UpdatedAt = timestamp,
            Version = newVersion
        };

        await SaveChangeBatchAsync(new[] { restoredEntity }, ct);

        var model = JsonSerializer.Deserialize<T>(restoredEntity.PayloadUtf8)
            ?? throw new InvalidOperationException($"Failed to deserialize restored entity {id}.");

        SetIdIfNeeded(model, id);

        try
        {
            await _adapter.UpsertAsync(model, exists: false, ct);
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(ex, "Failed to restore entity {Id} to DB.", id);
            throw;
        }
    }

    private Task<int> GetTargetVersionAsync(string typeName, CancellationToken ct)
    {
        if (_schemaManager is null) return Task.FromResult(1);
        var latest = _schemaManager.GetLatestVersion(typeName);
        return Task.FromResult(latest ?? 1);
    }

    private Task<(byte[] payload, int schemaVersion)> MigratePayloadIfNeeded(SyncEntity entity, int targetVersion, CancellationToken ct)
    {
        var payload = entity.PayloadUtf8;
        var version = entity.SchemaVersion;

        if (version >= targetVersion || _serviceProvider is null)
            return Task.FromResult((payload, version));

        var migrationManager = _serviceProvider.GetService(typeof(SchemaMigrationManager)) as SchemaMigrationManager;
        if (migrationManager is null)
            return Task.FromResult((payload, version));

        var jsonObj = JsonNode.Parse(payload) as JsonObject ?? new JsonObject();
        var migrated = UpgradeWithTypeKeyFallback(
            migrationManager,
            entity.TypeName,
            typeof(T).AssemblyQualifiedName,
            version,
            targetVersion,
            jsonObj);

        return Task.FromResult((JsonSerializer.SerializeToUtf8Bytes(migrated), targetVersion));
    }

    private static Task<JsonObject> UpgradeWithTypeKeyFallback(
        SchemaMigrationManager migrationManager,
        string incomingTypeName,
        string? localTypeName,
        int fromVersion,
        int toVersion,
        JsonObject payload)
    {
        var keys = BuildMigrationTypeKeys(incomingTypeName, localTypeName);
        Exception? lastMissingStep = null;

        foreach (var key in keys)
        {
            try
            {
                return Task.FromResult(migrationManager.Upgrade(key, fromVersion, toVersion, payload));
            }
            catch (InvalidOperationException ex)
                when (ex.Message.Contains("Missing migration step", StringComparison.OrdinalIgnoreCase))
            {
                lastMissingStep = ex;
            }
        }

        throw new InvalidOperationException(
            $"Missing migration step for type keys: {string.Join(", ", keys)}",
            lastMissingStep);
    }

    private static IReadOnlyList<string> BuildMigrationTypeKeys(string incomingTypeName, string? localTypeName)
    {
        var result = new List<string>();

        void AddVariants(string? raw)
        {
            if (string.IsNullOrWhiteSpace(raw)) return;

            result.Add(raw);
            var noAssembly = raw.Split(',')[0].Trim();
            result.Add(noAssembly);
            var dottedNested = noAssembly.Replace('+', '.');
            result.Add(dottedNested);

            var leaf = noAssembly;
            var plusIdx = leaf.LastIndexOf('+');
            if (plusIdx >= 0) leaf = leaf[(plusIdx + 1)..];
            var dotIdx = leaf.LastIndexOf('.');
            if (dotIdx >= 0) leaf = leaf[(dotIdx + 1)..];
            result.Add(leaf);
        }

        AddVariants(incomingTypeName);
        AddVariants(localTypeName);

        return result.Where(x => !string.IsNullOrWhiteSpace(x)).Distinct(StringComparer.Ordinal).ToList();
    }

    private SyncEntity ToSyncEntity(T model, DateTime updatedAtUtc, long version)
    {
        // Build SyncEntity from domain model and supplied version (synchronous)
        var id = GetOrSetId(model);
        var typeName = GetPreferredTypeName();
        var schemaVersion = _schemaManager?.GetLatestVersion(typeName) ?? 1;
        var payloadUtf8 = JsonSerializer.SerializeToUtf8Bytes(model);

        return new SyncEntity
        {
            Id = id,
            TypeName = typeName,
            SchemaVersion = schemaVersion,
            PayloadUtf8 = payloadUtf8,
            UpdatedAt = updatedAtUtc,
            IsDeleted = false,
            Version = version
        };
    }

    private Guid GetOrSetId(T model)
    {
        var idProp = GetIdProperty();
        if (idProp is null || idProp.PropertyType != typeof(Guid) || !idProp.CanRead || !idProp.CanWrite)
            throw new InvalidOperationException($"{typeof(T).Name} must expose writable Guid Id property.");

        var current = (Guid)(idProp.GetValue(model) ?? Guid.Empty);
        if (current != Guid.Empty) return current;

        var newId = Guid.NewGuid();
        idProp.SetValue(model, newId);
        return newId;
    }

    private void SetIdIfNeeded(T model, Guid id)
    {
        var idProp = GetIdProperty();
        if (idProp is null || idProp.PropertyType != typeof(Guid) || !idProp.CanWrite) return;
        idProp.SetValue(model, id);
    }

    private static PropertyInfo? GetIdProperty()
        => IdPropertyCache.GetOrAdd(
            typeof(T),
            static type => type.GetProperty("Id", BindingFlags.Public | BindingFlags.Instance));

    private Guid GetIdFromEntity(T entity)
    {
        var idProp = GetIdProperty();
        if (idProp is null || idProp.PropertyType != typeof(Guid)) return Guid.Empty;
        return (Guid)(idProp.GetValue(entity) ?? Guid.Empty);
    }

    private async Task SaveChangeBatchAsync(IReadOnlyCollection<SyncEntity> changes, CancellationToken ct)
    {
        var timestamp = changes.Count > 0 ? changes.Max(x => x.UpdatedAt) : DateTime.UtcNow;
        var batchId = BatchIdUtils.ComputeDeterministicBatchId(changes, timestamp);
        var batch = new ChangeBatch { Id = batchId, Timestamp = timestamp, Changes = changes.ToList() };
        await _changeLogStore.SaveBatchAsync(batch, ct);
    }

    private string GetPreferredTypeName() => typeof(T).FullName ?? typeof(T).Name;

    /// <summary>
    /// Deprecated: Use ApplyIncomingBatchAsync for better performance.
    /// </summary>
    [Obsolete("Use ApplyIncomingBatchAsync instead")]
    public Task ApplyIncomingAsync(SyncEntity incoming, CancellationToken ct = default)
    {
        if (incoming == null)
            throw new ArgumentNullException(nameof(incoming));

        // Wrap single entity in batch
        return ApplyIncomingBatchAsync(new[] { incoming }, ct);
    }
}