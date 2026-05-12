using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.DependencyInjection;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.Sync;

public sealed class P2PBackgroundSyncWorker : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IConfiguration _configuration;
    private readonly IPeerRegistry _peerRegistry;
    private readonly ILogger<P2PBackgroundSyncWorker> _logger;

    public P2PBackgroundSyncWorker(
        IServiceScopeFactory scopeFactory,
        IConfiguration configuration,
        IPeerRegistry peerRegistry,
        ILogger<P2PBackgroundSyncWorker> logger)
    {
        _scopeFactory = scopeFactory;
        _configuration = configuration;
        _peerRegistry = peerRegistry;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var enabled = _configuration.GetValue<bool?>("SyncFlow:Enabled") ?? false;
        if (!enabled)
        {
            _logger.LogInformation("P2P sync is disabled. Worker stopped.");
            return;
        }

        var intervalSec = _configuration.GetValue<int?>("SyncFlow:BackgroundSyncIntervalSeconds") ?? 15;
        var maxRetries = _configuration.GetValue<int?>("SyncFlow:MaxRetries") ?? 3;
        var interval = TimeSpan.FromSeconds(Math.Max(3, intervalSec)); // ✅ Min 3 sec

        _logger.LogInformation("P2PBackgroundSyncWorker started. Interval: {Interval}s, MaxRetries: {MaxRetries}", 
            interval.TotalSeconds, maxRetries);

        using var timer = new PeriodicTimer(interval);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                // ✅ Wait for timer tick (don't add extra delay)
                await timer.WaitForNextTickAsync(stoppingToken);

                var peers = _peerRegistry.GetActivePeers().ToList();
                
                if (peers.Count == 0)
                {
                    _logger.LogDebug("No active peers registered. Skipping sync cycle.");
                    continue;
                }

                _logger.LogInformation("P2PBackgroundSyncWorker: Starting sync cycle with {PeerCount} peer(s)", peers.Count);

                using var scope = _scopeFactory.CreateScope();
                var engine = scope.ServiceProvider.GetRequiredService<SyncEngine>();
                
                // ✅ Синхронизация со ВСЕМИ пирами параллельно
                var syncTasks = peers.Select(peer => 
                    SyncPeerWithRetry(engine, peer, maxRetries, stoppingToken)
                ).ToList();
                
                try
                {
                    await Task.WhenAll(syncTasks);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "P2PBackgroundSyncWorker: Unexpected error during parallel sync");
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                _logger.LogInformation("P2PBackgroundSyncWorker stopped by cancellation token.");
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "P2PBackgroundSyncWorker: Unexpected error in main loop");
            }
        }

        _logger.LogInformation("P2PBackgroundSyncWorker terminated.");
    }

    private async Task SyncPeerWithRetry(
        SyncEngine engine, 
        Uri peer, 
        int maxRetries, 
        CancellationToken stoppingToken)
    {
        var success = false;
        var attempts = 0;
        Exception? lastException = null;

        for (var attempt = 0; attempt < maxRetries; attempt++)
        {
            attempts = attempt + 1;

            try
            {
                _logger.LogInformation("Sync peer {Peer}: Attempt {Attempt}/{MaxRetries}", peer, attempts, maxRetries);

                var pullCount = await engine.PullAndApplyAsync(peer, stoppingToken);
                _logger.LogDebug("Sync peer {Peer}: Pulled {Count} changes", peer, pullCount);

                var pushResult = await engine.PushAsync(peer, stoppingToken);
                _logger.LogDebug("Sync peer {Peer}: Pushed {Count} changes (Success={Success})", peer, pushResult.ChangesCount, pushResult.Success);

                if (!pushResult.Success && pullCount == 0 && pushResult.ChangesCount == 0)
                {
                    // ✅ No data to sync → not an error
                    _logger.LogDebug("Sync peer {Peer}: No data to sync", peer);
                    success = true;
                    break;
                }

                if (!pushResult.Success && (pullCount > 0 || pushResult.ChangesCount > 0))
                {
                    // ✅ We had data but push failed → retry
                    throw new InvalidOperationException(
                        $"Push to {peer} failed (pulled={pullCount}, pushed={pushResult.ChangesCount})");
                }

                _logger.LogInformation("Sync peer {Peer}: SUCCESS (pulled={Pulled}, pushed={Pushed})", 
                    peer, pullCount, pushResult.ChangesCount);
                success = true;
                lastException = null;
                break;
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                _logger.LogInformation("Sync cancelled for {Peer}. Attempt {Attempt}", peer, attempts);
                break;
            }
            catch (Exception ex)
            {
                lastException = ex;
                _logger.LogWarning(ex, "Sync attempt {Attempt}/{MaxRetries} to {Peer} failed: {Message}", 
                    attempts, maxRetries, peer, ex.Message);

                if (attempt < maxRetries - 1)
                {
                    // ✅ Exponential backoff: 1s, 2s, 4s, ...
                    var delaySec = Math.Pow(2, attempt);
                    var delay = TimeSpan.FromSeconds(delaySec);
                    _logger.LogInformation("Retrying in {Delay}s (attempt {Attempt}/{MaxRetries})", 
                        delay.TotalSeconds, attempts, maxRetries);
                    
                    try
                    {
                        await Task.Delay(delay, stoppingToken);
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }
                }
            }
        }

        if (success)
        {
            _logger.LogInformation("Sync peer {Peer}: SUCCESS after {Attempts} attempt(s)", peer, attempts);
        }
        else
        {
            _logger.LogWarning("Sync peer {Peer}: FAILED after {Attempts} attempt(s). LastError: {Error}", 
                peer, attempts, lastException?.Message ?? "unknown");
        }
    }
}