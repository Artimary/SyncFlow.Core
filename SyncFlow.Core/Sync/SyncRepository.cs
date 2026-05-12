using System.Reflection;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;
using SyncFlow.Core.ConflictResolution;
using SyncFlow.Core.SchemaManagement.Classes;
using SyncFlow.Core.SchemaManagement.Interfaces;

namespace SyncFlow.Core.Sync;

public sealed class SyncRepository<T> : ISyncRepository<T> where T : class
{
    private readonly IEntityAdapter<T> _adapter;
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
        _mapper = mapper;
        _changeLogStore = changeLogStore;
        _conflictResolver = conflictResolver;
        _logger = logger;
        _serviceProvider = serviceProvider;
        _schemaManager = schemaManager;
    }

    public Task<T?> GetByIdAsync(Guid id, CancellationToken ct = default)
        => _adapter.GetByIdAsync(id);

    public async Task AddAsync(T entity, CancellationToken ct = default)
    {
        var syncEntity = ToSyncEntity(entity, DateTime.UtcNow);
        var id = GetOrSetId(entity);

        // Логируем ПЕРВЫМ, чтобы гарантировать запись в лог перед изменением БД
        try
        {
            await SaveChangeBatchAsync(syncEntity, ct);
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Failed to log add change for {Id}", id);
            throw;
        }

        // Затем пишем в БД
        try
        {
            await _adapter.AddAsync(entity);
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Failed to add entity {Id} after successful log write", id);
            throw;
        }
    }

    public async Task UpdateAsync(T entity, CancellationToken ct = default)
    {
        var syncEntity = ToSyncEntity(entity, DateTime.UtcNow);
        var id = GetOrSetId(entity);

        // Логируем ПЕРВЫМ
        try
        {
            await SaveChangeBatchAsync(syncEntity, ct);
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Failed to log update change for {Id}", id);
            throw;
        }

        // Затем пишем в БД
        try
        {
            await _adapter.UpdateAsync(entity);
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Failed to update entity {Id} after successful log write", id);
            throw;
        }
    }

    public async Task DeleteAsync(Guid id, CancellationToken ct = default)
    {
        var existing = await _adapter.GetByIdAsync(id);

        var typeNameForLog = GetPreferredTypeName();
        var versionForLog = _schemaManager?.GetLatestVersion(typeNameForLog) ?? 1;

        var syncEntity = existing is not null
            ? ToSyncEntity(existing, DateTime.UtcNow)
            : new SyncEntity
            {
                Id = id,
                TypeName = typeNameForLog,
                SchemaVersion = versionForLog,
                UpdatedAt = DateTime.UtcNow,
                IsDeleted = true,
                Payload = "{}"
            };

        syncEntity = syncEntity with { IsDeleted = true, UpdatedAt = DateTime.UtcNow };

        // Логируем ПЕРВЫМ
        try
        {
            await SaveChangeBatchAsync(syncEntity, ct);
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Failed to log delete change for {Id}", id);
            throw;
        }

        // Затем удаляем из БД
        try
        {
            await _adapter.DeleteAsync(id);
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Failed to delete entity {Id} after successful log write", id);
            throw;
        }
    }

    public Task<IEnumerable<T>> GetAllAsync(CancellationToken ct = default)
        => _adapter.GetAllAsync();

    public async Task ApplyIncomingAsync(SyncEntity incoming, CancellationToken ct = default)
    {
        if (incoming == null) throw new ArgumentNullException(nameof(incoming));

        _logger?.LogDebug("ApplyIncomingAsync: Processing incoming entity Id={Id}, TypeName={TypeName}, IsDeleted={IsDeleted}",
            incoming.Id, incoming.TypeName, incoming.IsDeleted);

        // single lookup - do not query DB multiple times to avoid EF tracking conflicts
        var existingModel = await _adapter.GetByIdAsync(incoming.Id);

        // determine target schema version (use incoming as fallback)
        var targetVersion = incoming.SchemaVersion;
        if (_schemaManager != null)
        {
            var latest = _schemaManager.GetLatestVersion(incoming.TypeName);
            if (latest.HasValue) targetVersion = Math.Max(targetVersion, latest.Value);
        }

        // upgrade incoming payload if needed (uses existing helper)
        var incomingPayload = JsonNode.Parse(incoming.Payload) as JsonObject ?? new JsonObject();
        if (incoming.SchemaVersion < targetVersion && _serviceProvider != null)
        {
            var migrationManager = _serviceProvider?
                .GetService(typeof(SchemaMigrationManager)) as SchemaMigrationManager;

            if (migrationManager is not null)
            {
                incomingPayload = UpgradeWithTypeKeyFallback(
                    migrationManager,
                    incoming.TypeName,
                    typeof(T).AssemblyQualifiedName,
                    incoming.SchemaVersion,
                    targetVersion,
                    incomingPayload);
                
                _logger?.LogDebug("ApplyIncomingAsync: Upgraded schema from v{FromVersion} to v{ToVersion} for {TypeName}",
                    incoming.SchemaVersion, targetVersion, incoming.TypeName);
            }
        }

        // If no local -> insert incoming (unless it's a tombstone)
        if (existingModel is null)
        {
            if (!incoming.IsDeleted)
            {
                var modelToAdd = _mapper != null
                    ? _mapper.ToModel<T>(incoming)
                    : JsonSerializer.Deserialize<T>(incoming.Payload)!;

                SetIdIfNeeded(modelToAdd, incoming.Id);

                // double-check before insert to avoid race conditions / duplicate inserts
                var doubleCheck = await _adapter.GetByIdAsync(incoming.Id);
                if (doubleCheck is null)
                {
                    try
                    {
                        await _adapter.AddAsync(modelToAdd);
                        _logger?.LogInformation("ApplyIncomingAsync: Successfully inserted entity Id={Id}, TypeName={TypeName}",
                            incoming.Id, incoming.TypeName);
                    }
                    catch (DbUpdateException ex) when (DbExceptionHelpers.IsDuplicateKeyException(ex))
                    {
                        // concurrent insert -> the row was created by another transaction;
                        // try to load and merge/update instead of failing the sync.
                        _logger?.LogWarning(ex, "ApplyIncomingAsync: Duplicate key on insert for Id={Id}. Attempting update instead.",
                            incoming.Id);

                        var existingAfterFail = await _adapter.GetByIdAsync(incoming.Id);
                        if (existingAfterFail is null)
                        {
                            // if still missing, rethrow to surface the unexpected error
                            _logger?.LogError(ex, "ApplyIncomingAsync: Failed to recover from duplicate-key. " +
                                "Row disappeared after insert attempt for Id={Id}", incoming.Id);
                            throw;
                        }

                        try
                        {
                            await _adapter.UpdateAsync(modelToAdd);
                            _logger?.LogInformation("ApplyIncomingAsync: Recovered from duplicate-key by updating Id={Id}", incoming.Id);
                        }
                        catch (DbUpdateException updateEx)
                        {
                            _logger?.LogError(updateEx, "ApplyIncomingAsync: Failed to update entity after duplicate-key. Id={Id}", incoming.Id);
                            throw;
                        }
                    }
                    catch (DbUpdateException ex)
                    {
                        // non-duplicate DB error -> log and rethrow
                        _logger?.LogError(ex, "ApplyIncomingAsync: Unexpected DbUpdateException on insert for Id={Id}", incoming.Id);
                        throw;
                    }
                }
                else
                {
                    // someone created it concurrently — perform update to ensure state matches incoming
                    _logger?.LogInformation("ApplyIncomingAsync: Entity already exists (race condition). Updating Id={Id}", incoming.Id);
                    await _adapter.UpdateAsync(modelToAdd);
                }
            }
            else
            {
                _logger?.LogInformation("ApplyIncomingAsync: Tombstone received (IsDeleted=true) but no local entity exists. Skipping. Id={Id}",
                    incoming.Id);
            }

            return;
        }

        // local exists -> resolve conflict once and apply single upsert path
        var localEntity = ToSyncEntity(existingModel, incoming.UpdatedAt);
        var winner = _conflictResolver?.Resolve(localEntity, incoming)
            ?? new LWWConflictResolver<SyncEntity>().Resolve(localEntity, incoming);

        _logger?.LogDebug("ApplyIncomingAsync: Conflict resolved. Winner Id={Id}, IsDeleted={IsDeleted}, UpdatedAt={UpdatedAt}",
            winner.Id, winner.IsDeleted, winner.UpdatedAt.ToString("O"));

        if (winner.IsDeleted)
        {
            // delete path
            try
            {
                await _adapter.DeleteAsync(winner.Id);
                _logger?.LogInformation("ApplyIncomingAsync: Successfully deleted entity Id={Id} (conflict winner)", winner.Id);
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "ApplyIncomingAsync: Failed to delete entity Id={Id} (conflict winner)", winner.Id);
                throw;
            }
            return;
        }

        // update path
        try
        {
            var updatedModel = _mapper != null ? _mapper.ToModel<T>(winner) : JsonSerializer.Deserialize<T>(winner.Payload)!;
            SetIdIfNeeded(updatedModel, winner.Id);
            await _adapter.UpdateAsync(updatedModel);
            _logger?.LogInformation("ApplyIncomingAsync: Successfully updated entity Id={Id} after conflict resolution", winner.Id);
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "ApplyIncomingAsync: Failed to update entity Id={Id} after conflict resolution", winner.Id);
            throw;
        }
    }

    private SyncEntity ToSyncEntity(T model, DateTime updatedAtUtc)
    {
        var id = GetOrSetId(model);
        var typeName = GetPreferredTypeName();
        var schemaVersion = _schemaManager?.GetLatestVersion(typeName) ?? 1;

        var syncEntity = _mapper.ToSyncEntity(typeName, schemaVersion, model, id, updatedAtUtc);
        return syncEntity with { IsDeleted = false };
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

            // remove assembly part from AQN
            var noAssembly = raw.Split(',')[0].Trim();
            result.Add(noAssembly);

            // normalized nested type representation
            var dottedNested = noAssembly.Replace('+', '.');
            result.Add(dottedNested);

            // short leaf name (handles Namespace.Type and Outer+Inner)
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

    private static string GetConsistentTypeName()
        => typeof(T).AssemblyQualifiedName
           ?? typeof(T).FullName
           ?? typeof(T).Name;

    private Guid GetOrSetId(T model)
    {
        var idProp = typeof(T).GetProperty("Id", BindingFlags.Public | BindingFlags.Instance);
        if (idProp is null || idProp.PropertyType != typeof(Guid) || !idProp.CanRead || !idProp.CanWrite)
            throw new InvalidOperationException($"{typeof(T).Name} must expose writable Guid Id property.");

        var current = (Guid)(idProp.GetValue(model) ?? Guid.Empty);
        if (current != Guid.Empty)
            return current;

        var newId = Guid.NewGuid();
        idProp.SetValue(model, newId);
        return newId;
    }

    private void SetIdIfNeeded(T model, Guid id)
    {
        var idProp = typeof(T).GetProperty("Id", BindingFlags.Public | BindingFlags.Instance);
        if (idProp is null || idProp.PropertyType != typeof(Guid) || !idProp.CanWrite) return;
        idProp.SetValue(model, id);
    }

    private async Task SaveChangeBatchAsync(SyncEntity entity, CancellationToken ct)
    {
        var changes = new List<SyncEntity> { entity };
        var timestamp = entity.UpdatedAt;

        var batch = new ChangeBatch
        {
            Id = ComputeDeterministicBatchId(changes, timestamp),
            Timestamp = entity.UpdatedAt == default ? DateTime.UtcNow : entity.UpdatedAt,
            Changes = new List<SyncEntity> { entity }
        };

        await _changeLogStore.SaveBatchAsync(batch, ct);
    }

    private SyncEntity Resolve(SyncEntity? local, SyncEntity incoming)
    {
        if (_conflictResolver is not null)
            return _conflictResolver.Resolve(local, incoming);

        if (local is null) return incoming;
        if (incoming.UpdatedAt >= local.UpdatedAt) return incoming;
        return local;
    }

    private static DateTime? TryGetUpdatedAt(T model)
    {
        var p = typeof(T).GetProperty("UpdatedAt", BindingFlags.Public | BindingFlags.Instance);
        if (p is null || !p.CanRead) return null;

        var value = p.GetValue(model);
        return value switch
        {
            DateTime dt => dt,
            DateTimeOffset dto => dto.UtcDateTime,
            _ => null
        };
    }

    /// <summary>
    /// Выбирает стабильный ключ типа для записи в ChangeLog / использования миграций.
    /// Предпочитает тот ключ, который уже зарегистрирован в ISchemaManager,
    /// в порядке: AssemblyQualifiedName, FullName, Name. Если ничего не найдено —
    /// возвращает FullName/AssemblyQualifiedName/Name по порядку.
    /// </summary>
    // private string GetPreferredTypeName()
    // {
    //     var aqn = typeof(T).AssemblyQualifiedName;
    //     var full = typeof(T).FullName;
    //     var name = typeof(T).Name;

    //     if (_schemaManager != null)
    //     {
    //         if (!string.IsNullOrWhiteSpace(aqn) && _schemaManager.GetLatestVersion(aqn).HasValue) return aqn;
    //         if (!string.IsNullOrWhiteSpace(full) && _schemaManager.GetLatestVersion(full).HasValue) return full;
    //         if (!string.IsNullOrWhiteSpace(name) && _schemaManager.GetLatestVersion(name).HasValue) return name;
    //     }

    //     // fallback: prefer AssemblyQualifiedName for exact matching (tests expect AQN), then FullName, then simple name
    //     return aqn ?? full ?? name ?? typeof(T).ToString();
    // }

    /// <summary>
    /// Deterministic batch ID computation — MUST match SyncEngine and SyncFlowEndpoints.
    /// </summary>
    private static Guid ComputeDeterministicBatchId(
        IReadOnlyCollection<SyncEntity> changes,
        DateTime timestamp)
    {
        if (changes == null || changes.Count == 0) return Guid.Empty;

        var canonical = string.Join(
            "\n",
            changes
                .OrderBy(c => c.UpdatedAt)
                .ThenBy(c => c.Id)
                .Select(c =>
                    $"{c.Id}|{c.TypeName}|{c.SchemaVersion}|{c.UpdatedAt.ToUniversalTime().Ticks}|{c.IsDeleted}|{c.Payload}"));

        var aggregate = $"{timestamp.ToUniversalTime().Ticks}\n{canonical}";
        var hash = System.Security.Cryptography.SHA256.HashData(
            System.Text.Encoding.UTF8.GetBytes(aggregate));
        var bytes = new byte[16];
        System.Array.Copy(hash, bytes, 16);
        return new Guid(bytes);
    }

    private string GetPreferredTypeName()
    {
        // Канонический формат: FullName
        var fullName = typeof(T).FullName;
        if (!string.IsNullOrWhiteSpace(fullName))
            return fullName;

        // fallback только если FullName недоступен
        return typeof(T).Name;
    }
}