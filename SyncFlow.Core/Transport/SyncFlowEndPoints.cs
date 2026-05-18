using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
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

        return endpoints;
    }

    private static SyncEntityWire ToWire(SyncEntity entity) => new()
    {
        Id = entity.Id,
        TypeName = entity.TypeName,
        SchemaVersion = entity.SchemaVersion,
        Payload = System.Text.Encoding.UTF8.GetString(entity.PayloadUtf8),
        UpdatedAt = entity.UpdatedAt,
        IsDeleted = entity.IsDeleted
    };

    private static SyncEntity ToInternal(SyncEntityWire entity) => new()
    {
        Id = entity.Id,
        TypeName = entity.TypeName,
        SchemaVersion = entity.SchemaVersion,
        PayloadUtf8 = System.Text.Encoding.UTF8.GetBytes(entity.Payload ?? "{}"),
        UpdatedAt = entity.UpdatedAt,
        IsDeleted = entity.IsDeleted
    };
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