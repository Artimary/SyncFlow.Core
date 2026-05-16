using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace SyncFlow.Core.ReadModel;

public sealed class ProjectionSyncWorker : BackgroundService
{
    private readonly IConfiguration _configuration;
    private readonly ILogger<ProjectionSyncWorker> _logger;

    public ProjectionSyncWorker(
        IConfiguration configuration,
        ILogger<ProjectionSyncWorker> logger)
    {
        _configuration = configuration;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var enabled = _configuration.GetValue<bool?>("SyncFlow:ProjectionSyncEnabled") ?? true;
        if (!enabled)
        {
            _logger.LogInformation("ProjectionSyncWorker is disabled.");
            return;
        }

        var intervalSec = _configuration.GetValue<int?>("SyncFlow:ProjectionSyncIntervalSeconds") ?? 30;
        var interval = TimeSpan.FromSeconds(Math.Max(1, intervalSec));
        var agentId = _configuration["SyncFlow:AgentId"] ?? "unknown";

        _logger.LogInformation("ProjectionSyncWorker started. Interval: {Interval}s", interval.TotalSeconds);

        await InitializeAllCaches(stoppingToken);

        using var timer = new PeriodicTimer(interval);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await timer.WaitForNextTickAsync(stoppingToken);

                var caches = ProjectionCacheRegistry.GetLiveCaches();
                if (caches.Count == 0)
                    continue;

                foreach (var cache in caches)
                {
                    try
                    {
                        await cache.SyncFromChangeLogAsync(agentId, stoppingToken);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogWarning(ex, "Projection cache sync failed");
                    }
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "ProjectionSyncWorker: Unexpected error");
            }
        }

        _logger.LogInformation("ProjectionSyncWorker stopped");
    }

    private static async Task InitializeAllCaches(CancellationToken ct)
    {
        var caches = ProjectionCacheRegistry.GetLiveCaches();
        foreach (var cache in caches)
            await cache.InitializeAsync(ct);
    }
}