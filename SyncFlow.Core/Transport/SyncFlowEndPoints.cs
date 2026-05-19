using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Interfaces;
using SyncFlow.Core.Sync;

namespace SyncFlow.Core.Transport;

public static class SyncFlowEndpoints
{
    private const string NextSinceHeaderName = "X-Sync-Next-Since";
    private const string NextOperationIdHeaderName = "X-Sync-Next-OperationId";

    public static IEndpointRouteBuilder MapSyncFlowEndpoints(this IEndpointRouteBuilder endpoints)
    {
        endpoints.MapGet("/api/sync/changes", async (
            DateTime? since,
            int limit,
            IChangeLogStore changeLogStore,
            IConfiguration configuration,
            HttpContext httpContext) =>
        {
            var agentId = configuration["SyncFlow:AgentId"] ?? "unknown";
            var timeFilter = since ?? DateTime.MinValue;
            var safeLimit = limit <= 0 ? 100 : Math.Min(limit, 10000);

            // Ask changeLogStore to return at most 'safeLimit' changes (it will load only needed batches)
            var rawBatches = await changeLogStore.GetChangesSinceAsync(agentId, timeFilter, safeLimit);

            var selectedChanges = new List<SyncEntity>();
            foreach (var batch in (rawBatches ?? Enumerable.Empty<ChangeBatch>()).OrderBy(b => b.Timestamp))
            {
                // iterate changes in deterministic order and accumulate until limit reached
                foreach (var change in batch.Changes.OrderBy(c => c.UpdatedAt).ThenBy(c => c.Id))
                {
                    selectedChanges.Add(change);
                    if (selectedChanges.Count >= safeLimit) break;
                }
                if (selectedChanges.Count >= safeLimit) break;
            }

            var lastChange = selectedChanges.Count > 0 ? selectedChanges[^1] : null;
            httpContext.Response.Headers[NextSinceHeaderName] =
                (lastChange?.UpdatedAt ?? timeFilter).ToString("O");
            httpContext.Response.Headers[NextOperationIdHeaderName] =
                lastChange?.Id.ToString() ?? string.Empty;

            var responseTimestamp = lastChange?.UpdatedAt ?? DateTime.UtcNow;

            var response = new ChangeBatchWire
            {
                Id = BatchIdUtils.ComputeDeterministicBatchId(selectedChanges, responseTimestamp),
                Timestamp = responseTimestamp,
                Changes = selectedChanges.Select(ToWire).ToList()
            };

            return Results.Ok(response);
        });

        endpoints.MapPost("/api/sync/apply", async (
            ChangeBatchWire batch,
            IChangeLogStore changeLogStore,
            SyncEngine syncEngine,
            ILoggerFactory loggerFactory) =>
        {
            var logger = loggerFactory.CreateLogger("SyncFlowEndpoints.Apply");

            if (batch?.Changes == null || batch.Changes.Count == 0)
            {
                return Results.Ok(new SyncApplyResponse { Applied = 0, Total = 0, AlreadyApplied = false, Message = "No changes" });
            }

            var internalBatch = new ChangeBatch
            {
                Id = batch.Id,
                Timestamp = batch.Timestamp,
                Changes = batch.Changes.Select(ToInternal).ToList()
            };

            var alreadyApplied = await changeLogStore.HasAppliedAsync(internalBatch.Id);
            if (alreadyApplied)
            {
                return Results.Ok(new SyncApplyResponse
                {
                    Applied = internalBatch.Changes.Count,
                    Total = internalBatch.Changes.Count,
                    AlreadyApplied = true,
                    Message = "Already applied"
                });
            }

            var appliedCount = await syncEngine.ApplyBatchAsync(internalBatch);

            return Results.Ok(new SyncApplyResponse
            {
                Applied = appliedCount,
                Total = internalBatch.Changes.Count,
                AlreadyApplied = await changeLogStore.HasAppliedAsync(internalBatch.Id),
                Message = appliedCount == 0 ? "No changes applied" : "Applied"
            });
        });

        endpoints.MapGet("/api/sync/schema", (
            string typeName,
            int version,
            ISchemaManager schemaManager) =>
        {
            if (string.IsNullOrWhiteSpace(typeName) || version <= 0)
                return Results.BadRequest("typeName and version are required.");

            var schema = schemaManager.Get(typeName, version);
            return schema is null ? Results.NotFound() : Results.Ok(schema);
        });

        endpoints.MapGet("/api/sync/peers", (IPeerRegistry registry) =>
            Results.Ok(registry.GetActivePeers()));

        endpoints.MapPost("/api/sync/peers", (
            RegisterPeerRequest request,
            IPeerRegistry registry,
            ILoggerFactory loggerFactory) =>
        {
            var logger = loggerFactory.CreateLogger("SyncFlowEndpoints");

            if (request is null || string.IsNullOrWhiteSpace(request.PeerUrl))
            {
                logger.LogWarning("Peer registration attempt with invalid request body.");
                return Results.BadRequest(new { error = "peerUrl is required." });
            }

            if (!Uri.TryCreate(request.PeerUrl, UriKind.Absolute, out var peer))
            {
                logger.LogWarning("Peer registration attempt with invalid URL: {Url}", request.PeerUrl);
                return Results.BadRequest(new { error = "Invalid peer URL format." });
            }

            var added = registry.RegisterPeer(peer);

            if (!added)
            {
                logger.LogInformation("Peer already registered or self-peer blocked: {Peer}", peer);
                return Results.Conflict(new { message = "Peer already registered or is self." });
            }

            logger.LogInformation("Peer registered: {Peer}", peer);
            return Results.Ok(new { message = "Peer registered." });
        });

        // New: list pending conflicts
        endpoints.MapGet("/api/sync/conflicts", async (
            [FromServices] IPendingConflictStore pendingConflictStore,
            CancellationToken ct) =>
        {
            if (pendingConflictStore is null) return Results.Ok(Array.Empty<object>());

            var list = (await pendingConflictStore.GetAllAsync(ct)).ToList();

            var dto = list.Select(r => new
            {
                r.Id,
                r.EntityId,
                r.TypeName,
                Local = r.Local is null ? null : ToWire(r.Local),
                Incoming = r.Incoming is null ? null : ToWire(r.Incoming),
                r.CreatedAt,
                r.UpdatedAt,
                r.IsResolved
            });

            return Results.Ok(dto);
        });

        // New: resolve a pending conflict (AcceptIncoming / AcceptLocal)
        endpoints.MapPost("/api/sync/conflicts/{id:guid}/resolve", async (
            Guid id,
            ResolveConflictRequest request,
            [FromServices] IPendingConflictStore pendingConflictStore,
            [FromServices] SyncEngine syncEngine,
            [FromServices] ILoggerFactory loggerFactory,
            CancellationToken ct) =>
        {
            var logger = loggerFactory.CreateLogger("SyncFlowEndpoints.Conflicts");

            if (pendingConflictStore is null)
                return Results.Problem("No IPendingConflictStore registered.", statusCode: 500);

            var record = await pendingConflictStore.GetByIdAsync(id, ct);
            if (record is null) return Results.NotFound();

            var actionText = (request?.Action ?? string.Empty).Trim();
            if (string.IsNullOrEmpty(actionText))
                return Results.BadRequest(new { error = "action is required" });

            if (string.Equals(actionText, "AcceptIncoming", StringComparison.OrdinalIgnoreCase)
                || string.Equals(actionText, "RemoteWins", StringComparison.OrdinalIgnoreCase))
            {
                if (record.Incoming is null)
                    return Results.BadRequest(new { error = "No incoming snapshot to apply." });

                var batch = new ChangeBatch
                {
                    Id = Guid.NewGuid(),
                    Timestamp = record.Incoming.UpdatedAt == default ? DateTime.UtcNow : record.Incoming.UpdatedAt,
                    Changes = new List<SyncEntity> { record.Incoming with { UpdatedAt = record.Incoming.UpdatedAt } }
                };

                var applied = await syncEngine.ApplyBatchAsync(batch, ct);

                record = record with
                {
                    IsResolved = true,
                    ResolvedAt = DateTime.UtcNow,
                    ResolvedBy = request?.ResolvedBy,
                    ResolutionNote = request?.Note,
                    UpdatedAt = DateTime.UtcNow
                };

                try { await pendingConflictStore.UpdateAsync(record, ct); } catch (Exception ex) { logger.LogError(ex, "Failed to update conflict record {Id}", id); }

                return Results.Ok(new { applied, message = "Incoming applied and conflict marked resolved." });
            }

            if (string.Equals(actionText, "AcceptLocal", StringComparison.OrdinalIgnoreCase)
                || string.Equals(actionText, "LocalWins", StringComparison.OrdinalIgnoreCase))
            {
                record = record with
                {
                    IsResolved = true,
                    ResolvedAt = DateTime.UtcNow,
                    ResolvedBy = request?.ResolvedBy,
                    ResolutionNote = request?.Note,
                    UpdatedAt = DateTime.UtcNow
                };

                try
                {
                    await pendingConflictStore.UpdateAsync(record, ct);
                }
                catch (Exception ex)
                {
                    logger.LogError(ex, "Failed to update conflict record {Id}", id);
                    return Results.Problem("Failed to persist conflict resolution.");
                }

                return Results.Ok(new { message = "Conflict marked resolved (local wins)." });
            }

            return Results.BadRequest(new { error = "Unsupported action. Use AcceptIncoming/RemoteWins or AcceptLocal/LocalWins." });
        });

        endpoints.MapPost("/api/sync/entities/{id:guid}/restore", async (
            Guid id,
            [FromServices] IChangeLogStore changeLogStore,
            [FromServices] IServiceProvider serviceProvider,
            [FromServices] ILoggerFactory loggerFactory,
            CancellationToken ct) =>
        {
            var logger = loggerFactory.CreateLogger("SyncFlowEndpoints.Restore");

            var deletedState = await changeLogStore.GetLastDeletedStateAsync(id, ct);
            if (deletedState is null)
            {
                logger.LogWarning("Restore attempt for entity {Id}: no deleted state found in change log.", id);
                return Results.NotFound(new { error = $"No deleted state found for entity {id}." });
            }

            if (!deletedState.IsDeleted)
            {
                logger.LogWarning("Restore attempt for entity {Id}: entity is not deleted.", id);
                return Results.BadRequest(new { error = "Entity is not deleted." });
            }

            try
            {
                // Dynamically get the adapter for the entity's type
                var adapterType = typeof(IEntityAdapter<>).MakeGenericType(
                    Type.GetType(deletedState.TypeName) ?? throw new InvalidOperationException(
                        $"Cannot resolve type '{deletedState.TypeName}' for restore."));

                var adapter = serviceProvider.GetService(adapterType)
                    ?? throw new InvalidOperationException(
                        $"No IEntityAdapter<> registered for type '{deletedState.TypeName}'."); 

                // Call RestoreAsync(id, payload, ct) via reflection
                var restoreMethod = adapterType.GetMethod("RestoreAsync",
                    new[] { typeof(Guid), typeof(byte[]), typeof(CancellationToken) })
                    ?? throw new InvalidOperationException(
                        $"RestoreAsync method not found on {adapterType.Name}.");

                var task = (Task)restoreMethod.Invoke(adapter, new object[] { id, deletedState.PayloadUtf8, ct })!;
                await task.ConfigureAwait(false);

                logger.LogInformation("Entity {Id} ({TypeName}) successfully restored.", id, deletedState.TypeName);
                return Results.Ok(new
                {
                    message = "Entity restored successfully.",
                    entityId = id,
                    typeName = deletedState.TypeName,
                    restoredAt = DateTime.UtcNow
                });
            }
            catch (InvalidOperationException ex)
            {
                logger.LogError(ex, "Restore failed for entity {Id}: {Message}", id, ex.Message);
                return Results.Problem(
                    ex.Message,
                    statusCode: 400,
                    title: "Restore Failed");
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Unexpected error during restore of entity {Id}.", id);
                return Results.Problem(
                    ex.Message,
                    statusCode: 500,
                    title: "Internal Server Error");
            }
        });

        return endpoints;
    }

    private static SyncEntityWire ToWire(SyncEntity entity) => new()
    {
        Id = entity.Id,
        TypeName = entity.TypeName,
        SchemaVersion = entity.SchemaVersion,
        Payload = System.Text.Encoding.UTF8.GetString(entity.PayloadUtf8),
        UpdatedAt = entity.UpdatedAt,
        IsDeleted = entity.IsDeleted,
        Version = entity.Version
    };

    private static SyncEntity ToInternal(SyncEntityWire entity) => new()
    {
        Id = entity.Id,
        TypeName = entity.TypeName,
        SchemaVersion = entity.SchemaVersion,
        PayloadUtf8 = System.Text.Encoding.UTF8.GetBytes(entity.Payload ?? "{}"),
        UpdatedAt = entity.UpdatedAt,
        IsDeleted = entity.IsDeleted,
        Version = entity.Version
    };

    private sealed class ResolveConflictRequest
    {
        public string? Action { get; set; }
        public string? ResolvedBy { get; set; }
        public string? Note { get; set; }
    }
}

public sealed class SyncApplyResponse
{
    public int Applied { get; set; }
    public int Total { get; set; }
    public bool AlreadyApplied { get; set; }
    public string Message { get; set; } = string.Empty;
}

public sealed class RegisterPeerRequest
{
    public string PeerUrl { get; set; } = string.Empty;
}
