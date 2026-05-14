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

    public SyncEngine(
        IChangeLogStore log,
        ISyncTransport transport,
        string agentId,
        IServiceProvider serviceProvider,
        ISchemaManager? schemaManager = null,
        IDynamicEntityMapper? dynamicMapper = null,
        ILogger<SyncEngine>? logger = null)
    {
        _log = log;
        _transport = transport;
        _agentId = agentId;
        _schemaManager = schemaManager;
        _dynamicMapper = dynamicMapper;
        _serviceProvider = serviceProvider;
        _logger = logger ?? NullLogger<SyncEngine>.Instance;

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

        ChangeBatch? batch;
        if (_transport is SyncFlow.Core.Sync.HttpTransport httpTransport)
        {
            batch = await httpTransport.PullAsyncWithOperationId(peer, cursor?.LastSyncTime, cursor?.LastOperationId, _pullLimit, ct);
        }
        else
        {
            batch = await _transport.PullAsync(peer, cursor?.LastSyncTime, _pullLimit, ct);
        }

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

        var sourceBatches = (await _log.GetChangesSinceAsync(_agentId, cursor?.LastSyncTime ?? DateTime.MinValue))
            ?.ToList() ?? new List<ChangeBatch>();

        if (sourceBatches.Count == 0)
            return new PushResult(false, 0);

        var changes = sourceBatches.SelectMany(b => b.Changes).ToList();
        if (changes.Count == 0)
            return new PushResult(false, 0);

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
            "Attempting Push to {Peer}. BatchId={BatchId}, Changes={Count}, Timestamp={Ts}, FirstChange={First}, LastChange={Last}",
            peer,
            batch.Id,
            batch.Changes.Count,
            batch.Timestamp.ToString("O"),
            batch.Changes.FirstOrDefault()?.Id.ToString() ?? "(none)",
            batch.Changes.LastOrDefault()?.Id.ToString() ?? "(none)");

        for (var attempt = 1; attempt <= _pushRetries; attempt++)
        {
            try
            {
                var pushed = await _transport.PushAsync(peer, batch, ct);
                if (pushed)
                {
                    _logger.LogInformation(
                        "Push successful to {Peer}. BatchId={BatchId}, Changes={Count}, Attempt={Attempt}",
                        peer,
                        batch.Id,
                        batch.Changes.Count,
                        attempt);

                    await _log.MarkDeliveredAsync(peer.ToString(), batch.Id, ct);

                    var nextCursorTime = MaxTimestamp(cursor?.LastSyncTime, batch.Timestamp);
                    var pushCursor = new SyncCursor
                    {
                        LastSyncTime = nextCursorTime,
                        LastOperationId = batch.Id
                    };
                    await _log.SetCursorAsync(cursorKey, pushCursor, ct);

                    return new PushResult(true, batch.Changes.Count);
                }

                _logger.LogWarning(
                    "Push attempt {Attempt}/{Retries} returned false. Not retrying because transport reported non-success without exception. Peer={Peer}, BatchId={BatchId}",
                    attempt,
                    _pushRetries,
                    peer,
                    batch.Id);

                break;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                _logger.LogWarning("Push cancelled by token. Peer={Peer}, BatchId={BatchId}, Attempt={Attempt}", peer, batch.Id, attempt);
                break;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(
                    ex,
                    "Exception during push attempt {Attempt}/{Retries} to {Peer}. BatchId={BatchId}",
                    attempt,
                    _pushRetries,
                    peer,
                    batch.Id);

                if (attempt < _pushRetries)
                {
                    try
                    {
                        var delaySeconds = _pushRetryDelaySeconds * (int)Math.Pow(2, attempt - 1);
                        var delay = TimeSpan.FromSeconds(delaySeconds);
                        _logger.LogDebug("Waiting {Delay} before next push attempt to {Peer}", delay, peer);
                        await Task.Delay(delay, ct);
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        _logger.LogDebug("Push retry delay cancelled.");
                        break;
                    }
                }
            }
        }

        _logger.LogWarning(
            "Push to {Peer} failed after {Retries} attempts. BatchId={BatchId}. Cursor not advanced.",
            peer,
            _pushRetries,
            batch.Id);

        return new PushResult(false, 0);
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

        var handlerCache = new Dictionary<string, (object Repo, MethodInfo ApplyMethod)>(StringComparer.Ordinal);

        foreach (var entity in changeBatch.Changes)
        {
            if (string.IsNullOrWhiteSpace(entity.TypeName))
            {
                var message = $"Missing TypeName for {entity.Id}";
                _logger.LogWarning("ApplyBatchAsync: {Message}", message);
                errors.Add(message);
                continue;
            }

            try
            {
                if (!handlerCache.TryGetValue(entity.TypeName, out var handler))
                {
                    var modelType = FindTypeInLoadedAssemblies(entity.TypeName) ?? typeof(object);
                    var repo = _serviceProvider.GetService(
                        typeof(ISyncRepository<>).MakeGenericType(modelType));

                    if (repo is null)
                    {
                        missingRepoCount++;
                        var message = $"No repository found for type {entity.TypeName}";
                        _logger.LogWarning("ApplyBatchAsync: {Message}", message);
                        errors.Add(message);
                        continue;
                    }

                    var applyMethod = repo.GetType().GetMethod(
                        "ApplyIncomingAsync",
                        BindingFlags.Public | BindingFlags.Instance);

                    if (applyMethod is null)
                    {
                        missingMethodCount++;
                        var message = $"ApplyIncomingAsync not found on repository for {entity.TypeName}";
                        _logger.LogWarning("ApplyBatchAsync: {Message}", message);
                        errors.Add(message);
                        continue;
                    }

                    handler = (repo, applyMethod);
                    handlerCache[entity.TypeName] = handler;
                }

                var task = (Task?)handler.ApplyMethod.Invoke(handler.Repo, new object[] { entity, ct });
                if (task is not null)
                    await task;

                applied++;
                _logger.LogDebug(
                    "ApplyBatchAsync: applied entity {Id} of type {TypeName}",
                    entity.Id,
                    entity.TypeName);
            }
            catch (TargetInvocationException tie) when (IsDuplicateKeyException(tie.InnerException))
            {
                duplicateKeyCount++;
                _logger.LogInformation(
                    "ApplyBatchAsync: duplicate key ignored for {TypeName}:{Id}",
                    entity.TypeName,
                    entity.Id);
            }
            catch (Exception ex) when (IsDuplicateKeyException(ex))
            {
                duplicateKeyCount++;
                _logger.LogInformation(
                    "ApplyBatchAsync: duplicate key ignored for {TypeName}:{Id}",
                    entity.TypeName,
                    entity.Id);
            }
            catch (Exception ex)
            {
                var message = $"{entity.TypeName}:{entity.Id} - {ex.Message}";
                _logger.LogWarning(ex, "ApplyBatchAsync: error applying entity {Id} of type {TypeName}", entity.Id, entity.TypeName);
                errors.Add(message);
            }
        }

        var successful = applied + duplicateKeyCount;

        _logger.LogInformation(
            "ApplyBatchAsync: BatchId={BatchId} completed. Applied={Applied}/{Total}, DuplicateKeysIgnored={DuplicateKeysIgnored}, Errors={ErrorCount}, MissingRepo={MissingRepo}, MissingMethod={MissingMethod}",
            changeBatch.Id,
            successful,
            changeBatch.Changes.Count,
            duplicateKeyCount,
            errors.Count,
            missingRepoCount,
            missingMethodCount);

        if (successful == 0)
        {
            _logger.LogWarning(
                "ApplyBatchAsync: BatchId={BatchId} had 0 successful changes. Reasons: {Reasons}",
                changeBatch.Id,
                string.Join(" | ", errors.Take(10)));

            return 0;
        }

        if (successful < changeBatch.Changes.Count || errors.Count > 0)
        {
            _logger.LogWarning(
                "ApplyBatchAsync: BatchId={BatchId} partially applied. Not marking delivered or saving batch. Reasons: {Reasons}",
                changeBatch.Id,
                string.Join(" | ", errors.Take(10)));

            return successful;
        }

        _logger.LogInformation("ApplyBatchAsync: saving batch {BatchId} and marking as delivered", changeBatch.Id);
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

        try
        {
            var direct = Type.GetType(typeName, false);
            if (direct != null) return direct;
        }
        catch
        {
        }

        foreach (var asm in AppDomain.CurrentDomain.GetAssemblies())
        {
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
                if (t.FullName == typeName || t.AssemblyQualifiedName == typeName)
                    return t;
            }
        }

        return null;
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

    private static bool IsDuplicateKeyException(Exception? ex)
    {
        if (ex == null) return false;

        var typeName = ex.GetType().Name;
        if (typeName.Equals("PostgresException", StringComparison.OrdinalIgnoreCase))
            return ex.ToString().IndexOf("23505", StringComparison.OrdinalIgnoreCase) >= 0
                || ex.Message?.IndexOf("duplicate key", StringComparison.OrdinalIgnoreCase) >= 0;

        if (ex is Microsoft.EntityFrameworkCore.DbUpdateException || ex is System.Data.Common.DbException)
            return ex.Message?.IndexOf("duplicate key", StringComparison.OrdinalIgnoreCase) >= 0
                || ex.Message?.IndexOf("unique constraint", StringComparison.OrdinalIgnoreCase) >= 0;

        return IsDuplicateKeyException(ex.InnerException);
    }
}

public sealed record PushResult(bool Success, int ChangesCount);