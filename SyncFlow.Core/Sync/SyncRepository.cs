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

    private static readonly ConcurrentDictionary<Type, PropertyInfo?> IdPropertyCache = new();

    public SyncRepository(
        IEntityAdapter<T> adapter,
        IDynamicEntityMapper mapper,
        IChangeLogStore changeLogStore,
        IConflictResolver<SyncEntity>? conflictResolver = null,
        ILogger<SyncRepository<T>>? logger = null,
        IServiceProvider? serviceProvider = null,
        ISchemaManager? schemaManager = null)
    {
        _adapter = adapter;
        _batchAdapter = adapter as IBatchEntityAdapter<T>;
        _mapper = mapper;
        _changeLogStore = changeLogStore;
        _conflictResolver = conflictResolver;
        _logger = logger;
        _serviceProvider = serviceProvider;
        _schemaManager = schemaManager;
    }

    // ========== Single entity commands (unchanged) ==========

    public async Task AddAsync(T entity, CancellationToken ct = default)
    {
        var syncEntity = ToSyncEntity(entity, DateTime.UtcNow);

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
        var syncEntities = entityList.Select(e => ToSyncEntity(e, timestamp)).ToList();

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


        var syncEntity = ToSyncEntity(entity, DateTime.UtcNow);
        syncEntity = syncEntity with { Version = newVersion };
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
        var syncEntities = entityList.Select(e => ToSyncEntity(e, timestamp)).ToList();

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
            ? ToSyncEntity(existing, timestamp)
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
                ? ToSyncEntity(existing, timestamp)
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

        // 1. Получить все ID входящих сущностей
        var ids = list.Select(e => e.Id).Distinct().ToList();

        // 2. Пакетное получение существующих локальных сущностей
        var existingMap = await GetExistingEntitiesByIdsAsync(ids, ct);

        // 3. Подготовить коллекции для массовых операций
        var toInsert = new List<T>();
        var toUpdate = new List<T>();
        var toDelete = new List<Guid>();

        var targetVersion = await GetTargetVersionAsync(list[0].TypeName, ct);

        foreach (var incomingEntity in list)
        {
            var existingModel = existingMap.GetValueOrDefault(incomingEntity.Id);

            // Миграция схемы (если нужно)
            var (payload, finalSchemaVersion) = await MigratePayloadIfNeeded(incomingEntity, targetVersion, ct);
            var processedIncoming = incomingEntity with { PayloadUtf8 = payload, SchemaVersion = finalSchemaVersion };

            if (existingModel is null)
            {
                if (processedIncoming.IsDeleted) continue; // нечего удалять

                var newModel = JsonSerializer.Deserialize<T>(processedIncoming.PayloadUtf8)!;
                SetIdIfNeeded(newModel, processedIncoming.Id);
                toInsert.Add(newModel);
                continue;
            }

            // Сущность существует – разрешаем конфликт
            var localEntity = ToSyncEntity(existingModel, processedIncoming.UpdatedAt);
            var winner = _conflictResolver?.Resolve(localEntity, processedIncoming)
                         ?? new LWWConflictResolver<SyncEntity>().Resolve(localEntity, processedIncoming);

            if (winner.IsDeleted)
            {
                toDelete.Add(winner.Id);
                continue;
            }

            var updatedModel = JsonSerializer.Deserialize<T>(winner.PayloadUtf8)!;
            SetIdIfNeeded(updatedModel, winner.Id);
            toUpdate.Add(updatedModel);
        }

        // 4. Массовое применение изменений через IBatchEntityAdapter (если доступен)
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
            // Fallback – поштучно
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

    private SyncEntity ToSyncEntity(T model, DateTime updatedAtUtc)
    {
        var sw = Stopwatch.StartNew();
        var id = GetOrSetId(model);
        var typeName = GetPreferredTypeName();
        var schemaVersion = _schemaManager?.GetLatestVersion(typeName) ?? 1;
        var payloadUtf8 = JsonSerializer.SerializeToUtf8Bytes(model);
        sw.Stop();

        _logger?.LogDebug("[TIMING] Serialized {TypeName} id {Id} in {ElapsedMs} ms",
            typeName, id, sw.Elapsed.TotalMilliseconds);

        return new SyncEntity
        {
            Id = id,
            TypeName = typeName,
            SchemaVersion = schemaVersion,
            PayloadUtf8 = payloadUtf8,
            UpdatedAt = updatedAtUtc,
            IsDeleted = false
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