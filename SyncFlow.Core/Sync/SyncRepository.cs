using System.Collections.Concurrent;
using System.Reflection;
using System.Text.Json;
using System.Text;
using System.Text.Json.Nodes;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.ConflictResolution;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Classes;
using SyncFlow.Core.SchemaManagement.Interfaces;
using System.Diagnostics;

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

    private static readonly ConcurrentDictionary<Type, PropertyInfo?> IdPropertyCache = new();

    // public Task<T?> GetByIdAsync(Guid id, CancellationToken ct = default)
    //     => _adapter.GetByIdAsync(id);

    public async Task AddAsync(T entity, CancellationToken ct = default)
    {
        var syncEntity = ToSyncEntity(entity, DateTime.UtcNow);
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

        var swTotal = Stopwatch.StartNew();
        
        var timestamp = DateTime.UtcNow;
        var swToSync = Stopwatch.StartNew();
        var syncEntities = entityList.Select(e => ToSyncEntity(e, timestamp)).ToList();
        swToSync.Stop();
        _logger?.LogInformation("[TIMING] ToSyncEntity for {Count} items took {Elapsed} ms", entityList.Count, swToSync.ElapsedMilliseconds);

        var swSaveBatch = Stopwatch.StartNew();
        await SaveChangeBatchAsync(syncEntities, ct);
        swSaveBatch.Stop();
        _logger?.LogInformation("[TIMING] SaveChangeBatchAsync for {Count} changes took {Elapsed} ms", syncEntities.Count, swSaveBatch.ElapsedMilliseconds);

        var swDb = Stopwatch.StartNew();
        try
        {
            if (_batchAdapter is not null)
                await _batchAdapter.AddRangeAsync(entityList, ct);
            else
                foreach (var entity in entityList) await _adapter.AddAsync(entity);
        }
        finally
        {
            swDb.Stop();
            _logger?.LogInformation("[TIMING] DB AddRangeAsync (or per-item) for {Count} items took {Elapsed} ms", entityList.Count, swDb.ElapsedMilliseconds);
        }
        swTotal.Stop();
        _logger?.LogInformation("[TIMING] AddRangeAsync TOTAL for {Count} items took {Elapsed} ms", entityList.Count, swTotal.ElapsedMilliseconds);
    }

    public async Task UpdateAsync(T entity, CancellationToken ct = default)
    {
        var syncEntity = ToSyncEntity(entity, DateTime.UtcNow);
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
            {
                await _batchAdapter.UpdateRangeAsync(entityList, ct);
            }
            else
            {
                foreach (var entity in entityList)
                    await _adapter.UpdateAsync(entity);
            }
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

        var syncEntity = existing is not null
            ? ToSyncEntity(existing, timestamp)
            : new SyncEntity
            {
                Id = id,
                TypeName = GetPreferredTypeName(),
                SchemaVersion = _schemaManager?.GetLatestVersion(GetPreferredTypeName()) ?? 1,
                UpdatedAt = timestamp,
                IsDeleted = true,
                PayloadUtf8 = Array.Empty<byte>()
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
                    PayloadUtf8 = Array.Empty<byte>()
                };

            syncEntities.Add(entity with { IsDeleted = true, UpdatedAt = timestamp });
        }

        await SaveChangeBatchAsync(syncEntities, ct);

        try
        {
            if (_batchAdapter is not null)
            {
                await _batchAdapter.DeleteRangeAsync(idList, ct);
            }
            else
            {
                foreach (var id in idList)
                    await _adapter.DeleteAsync(id);
            }
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(ex, "Failed to persist delete-range batch to DB.");
            throw;
        }
    }

    // public Task<IEnumerable<T>> GetAllAsync(CancellationToken ct = default)
    //     => _adapter.GetAllAsync();

    public async Task ApplyIncomingAsync(SyncEntity incoming, CancellationToken ct = default)
    {
        if (incoming == null) throw new ArgumentNullException(nameof(incoming));

        var existingModel = await _adapter.GetByIdAsync(incoming.Id);

        var targetVersion = incoming.SchemaVersion;
        if (_schemaManager != null)
        {
            var latest = _schemaManager.GetLatestVersion(incoming.TypeName);
            if (latest.HasValue)
                targetVersion = Math.Max(targetVersion, latest.Value);
        }

        var payloadUtf8 = incoming.PayloadUtf8;

        if (incoming.SchemaVersion < targetVersion && _serviceProvider != null)
        {
            var migrationManager = _serviceProvider.GetService(typeof(SchemaMigrationManager)) as SchemaMigrationManager;
            if (migrationManager is not null)
            {
                var jsonObj = JsonNode.Parse(payloadUtf8) as JsonObject ?? new JsonObject();
                var migratedObj = UpgradeWithTypeKeyFallback(
                    migrationManager,
                    incoming.TypeName,
                    typeof(T).AssemblyQualifiedName,
                    incoming.SchemaVersion,
                    targetVersion,
                    jsonObj);

                payloadUtf8 = JsonSerializer.SerializeToUtf8Bytes(migratedObj);
            }
        }

        incoming = incoming with { PayloadUtf8 = payloadUtf8, SchemaVersion = targetVersion };

        if (existingModel is null)
        {
            if (incoming.IsDeleted)
                return;

            var modelToWrite = JsonSerializer.Deserialize<T>(payloadUtf8)!;
            SetIdIfNeeded(modelToWrite, incoming.Id);
            await _adapter.UpsertAsync(modelToWrite, exists: false, ct);
            return;
        }

        var localEntity = ToSyncEntity(existingModel, incoming.UpdatedAt);

        var winner = _conflictResolver?.Resolve(localEntity, incoming)
            ?? new LWWConflictResolver<SyncEntity>().Resolve(localEntity, incoming);

        if (winner.IsDeleted)
        {
            await _adapter.DeleteAsync(winner.Id, exists: true, ct);
            return;
        }

        var updatedModel = JsonSerializer.Deserialize<T>(winner.PayloadUtf8)!;
        SetIdIfNeeded(updatedModel, winner.Id);
        await _adapter.UpsertAsync(updatedModel, exists: true, ct);
    }

    /// <summary>
    /// Преобразует модель в SyncEntity, но сохраняет Payload только как строку.
    /// Не строит JsonObject без необходимости.
    /// </summary>
    private SyncEntity ToSyncEntity(T model, DateTime updatedAtUtc)
    {
        var sw = Stopwatch.StartNew();
        var id = GetOrSetId(model);
        var typeName = GetPreferredTypeName();
        var schemaVersion = _schemaManager?.GetLatestVersion(typeName) ?? 1;
        var payloadUtf8 = JsonSerializer.SerializeToUtf8Bytes(model);
        sw.Stop();
        _logger?.LogDebug("[TIMING] Serialized {TypeName} id {Id} in {Elapsed} us", typeName, id, sw.ElapsedTicks * 1_000_000L / Stopwatch.Frequency);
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

    private static JsonObject UpgradeWithTypeKeyFallback(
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
                return migrationManager.Upgrade(key, fromVersion, toVersion, payload);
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
            if (plusIdx >= 0)
                leaf = leaf[(plusIdx + 1)..];

            var dotIdx = leaf.LastIndexOf('.');
            if (dotIdx >= 0)
                leaf = leaf[(dotIdx + 1)..];

            result.Add(leaf);
        }

        AddVariants(incomingTypeName);
        AddVariants(localTypeName);

        return result
            .Where(x => !string.IsNullOrWhiteSpace(x))
            .Distinct(StringComparer.Ordinal)
            .ToList();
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

    private async Task SaveChangeBatchAsync(IReadOnlyCollection<SyncEntity> changes, CancellationToken ct)
    {
        var timestamp = changes.Count > 0 ? changes.Max(x => x.UpdatedAt) : DateTime.UtcNow;
        
        var swHash = Stopwatch.StartNew();
        var batchId = BatchIdUtils.ComputeDeterministicBatchId(changes, timestamp);
        swHash.Stop();
        _logger?.LogInformation("[TIMING] ComputeDeterministicBatchId for {Count} changes took {Elapsed} ms", changes.Count, swHash.ElapsedMilliseconds);

        var batch = new ChangeBatch { Id = batchId, Timestamp = timestamp, Changes = changes.ToList() };
        
        var swStore = Stopwatch.StartNew();
        await _changeLogStore.SaveBatchAsync(batch, ct);
        swStore.Stop();
        _logger?.LogInformation("[TIMING] _changeLogStore.SaveBatchAsync for {Count} changes took {Elapsed} ms", changes.Count, swStore.ElapsedMilliseconds);
    }

    public async Task ApplyIncomingBatchAsync(IEnumerable<SyncEntity> incoming, CancellationToken ct = default)
    {
        var list = incoming?.ToList() ?? throw new ArgumentNullException(nameof(incoming));
        if (list.Count == 0)
            return;

        foreach (var entity in list)
            await ApplyIncomingAsync(entity, ct);
    }

    // public static Guid ComputeDeterministicBatchId(IReadOnlyCollection<SyncEntity> changes, DateTime timestamp)
    // {
    //     if (changes == null || changes.Count == 0) return Guid.Empty;

    //     var canonical = string.Join(
    //         "\n",
    //         changes
    //             .OrderBy(c => c.UpdatedAt)
    //             .ThenBy(c => c.Id)
    //             .Select(c =>
    //                 $"{c.Id}|{c.TypeName}|{c.SchemaVersion}|{c.UpdatedAt.ToUniversalTime().Ticks}|{c.IsDeleted}|{Convert.ToHexString(c.PayloadUtf8)}"));

    //     var aggregate = $"{timestamp.ToUniversalTime().Ticks}\n{canonical}";
    //     var data = Encoding.UTF8.GetBytes(aggregate);

    //     ulong h1 = FnV1a64(data);
    //     ulong h2 = SplitMix64(h1);

    //     var bytes = new byte[16];
    //     Array.Copy(BitConverter.GetBytes(h1), 0, bytes, 0, 8);
    //     Array.Copy(BitConverter.GetBytes(h2), 0, bytes, 8, 8);

    //     return new Guid(bytes);
    // }

    // private static ulong FnV1a64(byte[] data)
    // {
    //     const ulong offset = 14695981039346656037UL;
    //     const ulong prime = 1099511628211UL;
    //     ulong hash = offset;
    //     foreach (var b in data)
    //     {
    //         hash ^= b;
    //         hash *= prime;
    //     }
    //     return hash;
    // }

    // // SplitMix64 mixer to derive a second 64-bit value from the first one.
    // private static ulong SplitMix64(ulong x)
    // {
    //     x += 0x9E3779B97F4A7C15UL;
    //     x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9UL;
    //     x = (x ^ (x >> 27)) * 0x94D049BB133111EBUL;
    //     x = x ^ (x >> 31);
    //     return x;
    // }

    private string GetPreferredTypeName() => typeof(T).FullName ?? typeof(T).Name;
}