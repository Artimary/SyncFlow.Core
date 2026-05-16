using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Nodes;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Interfaces;
using System.Collections.Concurrent;

namespace SyncFlow.Core.Sync;

public sealed class SyncEngine
{
    private readonly IChangeLogStore _log;
    private readonly ISyncTransport _transport;
    private readonly string _agentId;
    private readonly ISchemaManager? _schemaManager;
    private readonly IDynamicEntityMapper? _dynamicMapper;
    private readonly IServiceProvider _serviceProvider;
    private readonly ILogger<SyncEngine> _logger;
    private readonly int _pullLimit;
    private readonly int _pushRetries;
    private readonly int _pushRetryDelaySeconds;
    private readonly IStorageExceptionClassifier _exceptionClassifier;

    private static readonly ConcurrentDictionary<string, Type?> TypeCache = new(StringComparer.Ordinal);

    public SyncEngine(
        IChangeLogStore log,
        ISyncTransport transport,
        string agentId,
        IServiceProvider serviceProvider,
        ISchemaManager? schemaManager = null,
        IDynamicEntityMapper? dynamicMapper = null,
        ILogger<SyncEngine>? logger = null,
        IStorageExceptionClassifier? exceptionClassifier = null)
    {
        _log = log;
        _transport = transport;
        _agentId = agentId;
        _schemaManager = schemaManager;
        _dynamicMapper = dynamicMapper;
        _serviceProvider = serviceProvider;
        _logger = logger ?? NullLogger<SyncEngine>.Instance;
        _exceptionClassifier = exceptionClassifier ?? new DefaultStorageExceptionClassifier();

        var configuration = serviceProvider.GetService<IConfiguration>();
        var pullLimitText = configuration?["SyncFlow:PullLimit"];
        _pullLimit = int.TryParse(pullLimitText, out var configuredPullLimit) && configuredPullLimit > 0
            ? configuredPullLimit
            : 1000;

        _pushRetries = int.TryParse(configuration?["SyncFlow:PushRetries"], out var pr) && pr > 0 ? pr : 3;
        _pushRetryDelaySeconds = int.TryParse(configuration?["SyncFlow:PushRetryDelaySeconds"], out var pd) && pd > 0 ? pd : 1;
    }

    public async Task<int> PullAndApplyAsync(Uri peer, CancellationToken ct = default)
    {
        _logger.LogDebug("PullAndApplyAsync: start peer={Peer}", peer);

        var cursorKey = peer.ToString();
        var cursor = await _log.GetCursorAsync(cursorKey, ct);

        var batch = await _transport.PullAsync(peer, cursor?.LastSyncTime, _pullLimit, ct);

        if (batch == null || batch.Changes == null || batch.Changes.Count == 0)
        {
            _logger.LogDebug("PullAndApplyAsync: no changes from {Peer}", peer);
            return 0;
        }

        _logger.LogInformation(
            "PullAndApplyAsync: received BatchId={BatchId} Changes={Count} from {Peer}",
            batch.Id,
            batch.Changes.Count,
            peer);

        if (await _log.HasAppliedAsync(batch.Id, ct))
        {
            var nextCursorTime = MaxTimestamp(cursor?.LastSyncTime, ResolveBatchTimestamp(batch));
            var nextCursor = new SyncCursor
            {
                LastSyncTime = nextCursorTime,
                LastOperationId = batch.Changes.Count > 0 ? batch.Changes[^1].Id : cursor?.LastOperationId
            };

            await _log.SetCursorAsync(cursorKey, nextCursor, ct);
            await _log.MarkDeliveredAsync(cursorKey, batch.Id, ct);

            _logger.LogInformation("PullAndApplyAsync: batch {BatchId} already applied locally", batch.Id);
            return 0;
        }

        if (_schemaManager != null)
        {
            var requiredSchemas = batch.Changes
                .Where(c => !string.IsNullOrWhiteSpace(c.TypeName) && c.SchemaVersion > 0)
                .Select(c => (TypeName: c.TypeName, SchemaVersion: c.SchemaVersion))
                .Distinct()
                .ToList();

            foreach (var schema in requiredSchemas)
            {
                var localSchema = _schemaManager.Get(schema.TypeName, schema.SchemaVersion);
                if (localSchema != null)
                    continue;

                var remoteSchema = await _transport.GetSchemaAsync(peer, schema.TypeName, schema.SchemaVersion, ct);
                if (remoteSchema != null)
                    _schemaManager.Register(remoteSchema);
            }
        }

        var applied = await ApplyBatchAsync(batch, ct);

        if (applied == 0)
        {
            _logger.LogWarning(
                "PullAndApplyAsync: applied 0 changes from {Peer} BatchId={BatchId}. Cursor not advanced.",
                peer,
                batch.Id);
            return 0;
        }

        if (applied < batch.Changes.Count)
        {
            _logger.LogWarning(
                "PullAndApplyAsync: partial apply {Applied}/{Total} from {Peer} BatchId={BatchId}. Cursor not advanced.",
                applied,
                batch.Changes.Count,
                peer,
                batch.Id);
            return applied;
        }

        var resolvedTs = ResolveBatchTimestamp(batch);
        var advanceCursor = new SyncCursor
        {
            LastSyncTime = MaxTimestamp(cursor?.LastSyncTime, resolvedTs),
            LastOperationId = batch.Changes.Count > 0 ? batch.Changes[^1].Id : cursor?.LastOperationId
        };

        await _log.SetCursorAsync(cursorKey, advanceCursor, ct);
        await _log.MarkDeliveredAsync(cursorKey, batch.Id, ct);

        _logger.LogInformation("PullAndApplyAsync: fully applied and advanced cursor for BatchId={BatchId}", batch.Id);
        return applied;
    }

    public async Task<PushResult> PushAsync(Uri peer, CancellationToken ct = default)
    {
        var cursorKey = $"{peer}_push";
        var cursor = await _log.GetCursorAsync(cursorKey, ct);
        var since = cursor?.LastSyncTime ?? DateTime.MinValue;

        var maxBatchSize = _serviceProvider.GetService<IConfiguration>()?
            .GetValue<int>("SyncFlow:PushBatchSize") ?? 1000;

        var totalSent = 0;
        var lastBatchTimestamp = since;
        Guid lastBatchId = Guid.Empty;

        while (true)
        {
            // Получаем не более maxBatchSize изменений
            var sourceBatches = (await _log.GetChangesSinceAsync(_agentId, since, maxBatchSize, ct))
                ?.ToList() ?? new List<ChangeBatch>();

            if (sourceBatches.Count == 0)
                break;

            var changes = sourceBatches.SelectMany(b => b.Changes).ToList();
            if (changes.Count == 0)
                break;

            var batchTimestamp = sourceBatches.Max(b => b.Timestamp);
            if (batchTimestamp == default)
                batchTimestamp = DateTime.UtcNow;

            var batch = new ChangeBatch
            {
                Id = BatchIdUtils.ComputeDeterministicBatchId(changes, batchTimestamp),
                Timestamp = batchTimestamp,
                Changes = changes
            };

            _logger.LogInformation(
                "Attempting Push chunk to {Peer}. Chunk size: {ChunkSize}, BatchId={BatchId}, Total sent so far: {TotalSent}",
                peer, changes.Count, batch.Id, totalSent);

            var pushed = false;
            for (var attempt = 1; attempt <= _pushRetries; attempt++)
            {
                try
                {
                    pushed = await _transport.PushAsync(peer, batch, ct);
                    if (pushed)
                    {
                        _logger.LogInformation("Push chunk successful to {Peer}. BatchId={BatchId}, Attempt={Attempt}", peer, batch.Id, attempt);
                        break;
                    }

                    _logger.LogWarning("Push chunk attempt {Attempt}/{Retries} returned false for {Peer}. BatchId={BatchId}", attempt, _pushRetries, peer, batch.Id);
                    if (attempt < _pushRetries)
                    {
                        var delaySec = _pushRetryDelaySeconds * (int)Math.Pow(2, attempt - 1);
                        await Task.Delay(TimeSpan.FromSeconds(delaySec), ct);
                    }
                }
                catch (Exception ex) when (attempt < _pushRetries)
                {
                    _logger.LogWarning(ex, "Push chunk attempt {Attempt}/{Retries} failed for {Peer}", attempt, _pushRetries, peer);
                    var delaySec = _pushRetryDelaySeconds * (int)Math.Pow(2, attempt - 1);
                    await Task.Delay(TimeSpan.FromSeconds(delaySec), ct);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Push chunk failed permanently for {Peer}", peer);
                    return new PushResult(false, totalSent);
                }
            }

            if (!pushed)
            {
                _logger.LogWarning("Push chunk failed after retries. Aborting push for {Peer}", peer);
                return new PushResult(false, totalSent);
            }

            // Отмечаем каждый батч как доставленный
            foreach (var b in sourceBatches)
                await _log.MarkDeliveredAsync(peer.ToString(), b.Id, ct);

            totalSent += changes.Count;
            lastBatchTimestamp = batchTimestamp;
            lastBatchId = batch.Id;
            since = batchTimestamp; // сдвигаем since для следующей итерации

            if (changes.Count < maxBatchSize)
                break;
        }

        if (totalSent == 0)
            return new PushResult(false, 0);

        // Обновляем курсор один раз после успешной отправки всех частей
        var pushCursor = new SyncCursor
        {
            LastSyncTime = lastBatchTimestamp,
            LastOperationId = lastBatchId
        };
        await _log.SetCursorAsync(cursorKey, pushCursor, ct);

        _logger.LogInformation("Push to {Peer} completed. Total changes sent: {TotalSent}", peer, totalSent);
        return new PushResult(true, totalSent);
    }

    public async Task<int> ApplyBatchAsync(ChangeBatch changeBatch, CancellationToken ct = default)
    {
        if (changeBatch == null || changeBatch.Changes == null || changeBatch.Changes.Count == 0)
            return 0;

        if (await _log.HasAppliedAsync(changeBatch.Id, ct))
        {
            _logger.LogInformation("ApplyBatchAsync: BatchId={BatchId} already applied, skipping", changeBatch.Id);
            return 0;
        }

        _logger.LogInformation(
            "ApplyBatchAsync: start BatchId={BatchId} with {Count} changes",
            changeBatch.Id,
            changeBatch.Changes.Count);

        var applied = 0;
        var duplicateKeyCount = 0;
        var errors = new List<string>();
        var missingRepoCount = 0;
        var missingMethodCount = 0;

        var groupedByType = changeBatch.Changes
            .Where(e => !string.IsNullOrWhiteSpace(e.TypeName))
            .GroupBy(e => e.TypeName, StringComparer.Ordinal);

        foreach (var group in groupedByType)
        {
            try
            {
                var entityTypeName = group.Key;
                var entities = group.ToList();

                var modelType = FindTypeInLoadedAssemblies(entityTypeName) ?? typeof(object);
                var repo = _serviceProvider.GetService(typeof(ISyncCommandRepository<>).MakeGenericType(modelType));

                if (repo is null)
                {
                    missingRepoCount++;
                    errors.Add($"No repository found for type {entityTypeName}");
                    continue;
                }

                var batchMethod = repo.GetType().GetMethod(
                    "ApplyIncomingBatchAsync",
                    BindingFlags.Public | BindingFlags.Instance);

                if (batchMethod is null)
                {
                    missingMethodCount++;
                    errors.Add($"ApplyIncomingBatchAsync not found on repository for {entityTypeName}");
                    continue;
                }

                var task = (Task?)batchMethod.Invoke(repo, new object[] { entities, ct });
                if (task is not null)
                    await task;

                applied += entities.Count;

                _logger.LogDebug(
                    "ApplyBatchAsync: applied {Count} entities of type {TypeName}",
                    entities.Count,
                    entityTypeName);
            }
            catch (TargetInvocationException tie) when (_exceptionClassifier.IsDuplicateKey(tie.InnerException))
            {
                duplicateKeyCount++;
            }
            catch (Exception ex) when (_exceptionClassifier.IsDuplicateKey(ex))
            {
                duplicateKeyCount++;
            }
            catch (Exception ex)
            {
                var message = $"{group.Key} - {ex.Message}";
                _logger.LogWarning(ex, "ApplyBatchAsync: error applying batch for type {TypeName}", group.Key);
                errors.Add(message);
            }
        }

        var successful = applied + duplicateKeyCount;

        if (successful == 0)
            return 0;

        if (successful < changeBatch.Changes.Count || errors.Count > 0)
            return successful;

        await _log.SaveBatchAsync(changeBatch, ct);
        await _log.MarkDeliveredAsync(_agentId, changeBatch.Id, ct);

        return successful;
    }

    private static DateTime ResolveBatchTimestamp(ChangeBatch batch)
        => batch.Timestamp == default ? DateTime.UtcNow : batch.Timestamp;

    private static DateTime MaxTimestamp(DateTime? current, DateTime candidate)
    {
        if (candidate == default) return current ?? DateTime.UtcNow;
        if (current is null) return candidate;
        return candidate > current.Value ? candidate : current.Value;
    }

    private static Type? FindTypeInLoadedAssemblies(string typeName)
    {
        if (string.IsNullOrWhiteSpace(typeName)) return null;

        return TypeCache.GetOrAdd(typeName, static tn =>
        {
            try
            {
                var direct = Type.GetType(tn, false);
                if (direct != null) return direct;
            }
            catch { }

            foreach (var asm in AppDomain.CurrentDomain.GetAssemblies())
            {
                try
                {
                    // fast path: try assembly.GetType
                    var tFast = asm.GetType(tn, false);
                    if (tFast != null) return tFast;
                }
                catch { /* ignore and continue */ }

                Type[] types;
                try
                {
                    types = asm.GetTypes();
                }
                catch
                {
                    continue;
                }

                foreach (var t in types)
                {
                    if (t.FullName == tn || t.AssemblyQualifiedName == tn)
                        return t;
                }
            }

            return null;
        });
    }

    public async Task SyncWithPeerAsync(Uri peer, CancellationToken ct)
    {
        _logger?.LogInformation("🔄 Starting sync with {Peer}", peer);

        try
        {
            var cursorKey = peer.ToString();
            var cursor = await _log.GetCursorAsync(cursorKey, ct);

            var batch = await _transport.PullAsync(peer, cursor?.LastSyncTime, ct: ct);
            _logger?.LogInformation(
                "✅ Pulled {Count} changes from {Peer}",
                batch?.Changes.Count ?? 0,
                peer);
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "❌ Failed to sync with {Peer}", peer);
            throw;
        }
    }

    private string GetRegisteredSchemasSummary()
    {
        if (_schemaManager == null)
            return "SchemaManager not available";

        try
        {
            var schemasField = _schemaManager.GetType()
                .GetField("_schemas", BindingFlags.NonPublic | BindingFlags.Instance);

            if (schemasField?.GetValue(_schemaManager) is System.Collections.IDictionary schemas)
            {
                var typeNames = schemas.Keys.Cast<string>().OrderBy(x => x).ToList();
                return typeNames.Count == 0
                    ? "(no schemas registered)"
                    : string.Join(", ", typeNames);
            }

            return "(unable to enumerate schemas)";
        }
        catch
        {
            return "(error reading schemas)";
        }
    }

    private sealed class DefaultStorageExceptionClassifier : IStorageExceptionClassifier
    {
        public bool IsDuplicateKey(Exception? ex) => false;
    }
}

public sealed record PushResult(bool Success, int ChangesCount);