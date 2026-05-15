using System.Reflection;
using System.Text;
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

public sealed class SyncRepository<T> : ISyncCommandRepository<T> where T : class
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

    // public Task<T?> GetByIdAsync(Guid id, CancellationToken ct = default)
    //     => _adapter.GetByIdAsync(id);

    public async Task AddAsync(T entity, CancellationToken ct = default)
    {
        var syncEntity = ToSyncEntity(entity, DateTime.UtcNow);
        var id = GetOrSetId(entity);

        try
        {
            await SaveChangeBatchAsync(syncEntity, ct);
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Failed to log add change for {Id}", id);
            throw;
        }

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

        try
        {
            await SaveChangeBatchAsync(syncEntity, ct);
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Failed to log update change for {Id}", id);
            throw;
        }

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
                PayloadUtf8 = Array.Empty<byte>()
            };

        syncEntity = syncEntity with { IsDeleted = true, UpdatedAt = DateTime.UtcNow };

        try
        {
            await SaveChangeBatchAsync(syncEntity, ct);
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Failed to log delete change for {Id}", id);
            throw;
        }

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
        var id = GetOrSetId(model);
        var typeName = GetPreferredTypeName();
        var schemaVersion = _schemaManager?.GetLatestVersion(typeName) ?? 1;

        return new SyncEntity
        {
            Id = id,
            TypeName = typeName,
            SchemaVersion = schemaVersion,
            PayloadUtf8 = JsonSerializer.SerializeToUtf8Bytes(model),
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

        var batch = new ChangeBatch
        {
            Id = ComputeDeterministicBatchId(changes, entity.UpdatedAt),
            Timestamp = entity.UpdatedAt == default ? DateTime.UtcNow : entity.UpdatedAt,
            Changes = changes
        };

        await _changeLogStore.SaveBatchAsync(batch, ct);
    }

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
                    $"{c.Id}|{c.TypeName}|{c.SchemaVersion}|{c.UpdatedAt.ToUniversalTime().Ticks}|{c.IsDeleted}|{Convert.ToHexString(c.PayloadUtf8)}"));

        var aggregate = $"{timestamp.ToUniversalTime().Ticks}\n{canonical}";
        var hash = System.Security.Cryptography.SHA256.HashData(Encoding.UTF8.GetBytes(aggregate));
        var bytes = new byte[16];
        Array.Copy(hash, bytes, 16);
        return new Guid(bytes);
    }

    private string GetPreferredTypeName()
    {
        var fullName = typeof(T).FullName;
        if (!string.IsNullOrWhiteSpace(fullName))
            return fullName;

        return typeof(T).Name;
    }
}