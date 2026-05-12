using System;
using System.Linq;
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

            var rawBatches = await changeLogStore.GetChangesSinceAsync(agentId, timeFilter);

            var selectedChanges = rawBatches
                .SelectMany(b => b.Changes)
                .OrderBy(c => c.UpdatedAt)
                .ThenBy(c => c.Id)
                .Take(safeLimit)
                .ToList();

            var nextSince = selectedChanges.Count > 0 ? selectedChanges[^1] : null;

            // Semantics:
            // - X-Sync-Next-Since is the recommended cursor for the next GET /api/sync/changes call.
            // - It is deterministic for the returned page and may be reused safely on retry.

            httpContext.Response.Headers[NextSinceHeaderName] =
                (nextSince?.UpdatedAt ?? timeFilter).ToString("O");

            httpContext.Response.Headers[NextOperationIdHeaderName] =
                nextSince?.Id.ToString() ?? string.Empty;

            var responseTimestamp = nextSince?.UpdatedAt ?? DateTime.UtcNow;

            var response = new ChangeBatch
            {
                Id = BatchIdUtils.ComputeDeterministicBatchId(selectedChanges, responseTimestamp),
                Timestamp = responseTimestamp,
                Changes = selectedChanges
            };

            return Results.Ok(response);
        });

        endpoints.MapPost("/api/sync/apply", async (
            ChangeBatch batch,
            IChangeLogStore changeLogStore,
            SyncEngine syncEngine,
            ILoggerFactory loggerFactory) =>
        {
            var logger = loggerFactory.CreateLogger("SyncFlowEndpoints.Apply");

            if (batch?.Changes == null || batch.Changes.Count == 0)
            {
                logger.LogWarning("POST /api/sync/apply: Empty batch received");
                return Results.Ok(new SyncApplyResponse
                {
                    Applied = 0,
                    Total = 0,
                    AlreadyApplied = false,
                    Message = "No changes"
                });
            }

            logger.LogInformation("POST /api/sync/apply: BatchId={BatchId}, Changes={Count}", 
                batch.Id, batch.Changes.Count);

            // ✅ Check HasAppliedAsync FIRST before attempting to apply
            var alreadyApplied = await changeLogStore.HasAppliedAsync(batch.Id);
            logger.LogInformation("HasAppliedAsync(BatchId={BatchId}): {AlreadyApplied}", 
                batch.Id, alreadyApplied);

            if (alreadyApplied)
            {
                logger.LogInformation("Batch {BatchId} already applied, returning success without re-applying", batch.Id);
                return Results.Ok(new SyncApplyResponse
                {
                    Applied = batch.Changes.Count,
                    Total = batch.Changes.Count,
                    AlreadyApplied = true,
                    Message = "Already applied"
                });
            }

            logger.LogInformation("Attempting to apply batch {BatchId} with {Count} changes", 
                batch.Id, batch.Changes.Count);

            var appliedCount = await syncEngine.ApplyBatchAsync(batch);

            logger.LogInformation("ApplyBatchAsync returned: Applied={Applied}/{Total} for BatchId={BatchId}", 
                appliedCount, batch.Changes.Count, batch.Id);

            if (appliedCount == 0)
            {
                logger.LogWarning("ApplyBatchAsync returned 0 applied changes for BatchId={BatchId}. " +
                    "This may indicate: (1) Repository not found, (2) All entities already exist, (3) Errors during apply",
                    batch.Id);
            }

            return Results.Ok(new SyncApplyResponse
            {
                Applied = appliedCount,
                Total = batch.Changes.Count,
                AlreadyApplied = appliedCount == batch.Changes.Count,
                Message = "Applied"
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
