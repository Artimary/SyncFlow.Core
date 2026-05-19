using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.ConflictResolution;
using SyncFlow.Core.Models;
using SyncFlow.Core.Providers;
using SyncFlow.Core.SchemaManagement.Classes;
using SyncFlow.Core.SchemaManagement.Interfaces;
using SyncFlow.Core.Sync;

namespace SyncFlow.Core;

public static class SyncFlowServiceCollectionExtensions
{
    public static IServiceCollection AddSyncFlow(this IServiceCollection services, IConfiguration config)
    {
        services.AddLogging();

        var syncRoot = config["SyncFlow:DataRoot"]
            ?? Path.Combine(AppContext.BaseDirectory, "SyncData");

        var changeLogPath = config["SyncFlow:ChangeLogPath"]
            ?? Path.Combine(syncRoot, "changes.ndjson");

        var eventLogPath = config["SyncFlow:EventLogPath"]
            ?? Path.Combine(syncRoot, "events.ndjson");

        var pendingConflictsPath = config["SyncFlow:PendingConflictsPath"]
            ?? Path.Combine(syncRoot, "pending_conflicts.json");

        var backupDir = config["SyncFlow:BackupDir"]
            ?? Path.Combine(syncRoot, "Backups");

        Directory.CreateDirectory(syncRoot);
        Directory.CreateDirectory(backupDir);

        if (!File.Exists(changeLogPath))
            File.WriteAllText(changeLogPath, "[]");

        if (!File.Exists(eventLogPath))
            File.WriteAllText(eventLogPath, "[]");

        services.AddSingleton<IChangeLogStore>(_ => new FileChangeLogStore(changeLogPath));
        services.AddSingleton<IPendingConflictStore>(_ => new FilePendingConflictStore(pendingConflictsPath));
        services.AddSingleton<IDynamicEntityMapper, DynamicEntityMapper>();
        services.AddSingleton<ISchemaManager, SchemaRegistry>();
        services.AddSingleton<IPeerRegistry>(sp =>
        {
            var config = sp.GetRequiredService<IConfiguration>();
            var logger = sp.GetService<ILogger<PeerRegistry>>();
            return new PeerRegistry(config, logger);
        });

        services.AddHttpClient<HttpTransport>();
        services.AddScoped<ISyncTransport>(sp => sp.GetRequiredService<HttpTransport>());

        services.AddSingleton<SchemaMigrationManager>();

        services.AddSingleton<DynamicConflictResolver>(sp =>
        {
            var migrationManager = sp.GetRequiredService<SchemaMigrationManager>();
            var logger = sp.GetService<ILogger<DynamicConflictResolver>>();
            return new DynamicConflictResolver(migrationManager, logger);
        });

        services.AddScoped(typeof(ISyncCommandRepository<>), typeof(SyncRepository<>));

        services.AddScoped(typeof(ISyncReadRepository<>), typeof(SyncReadRepository<>));


        // SyncFlow:ConflictResolver = "LWW" (default) | "Dynamic"
        services.AddScoped<IConflictResolver<SyncEntity>>(sp =>
        {
            var mode = config["SyncFlow:ConflictResolver"];

            if (string.Equals(mode, "Dynamic", StringComparison.OrdinalIgnoreCase))
            {
                var dynamicResolver = sp.GetRequiredService<DynamicConflictResolver>();
                return new DynamicSyncEntityConflictResolver(dynamicResolver);
            }

            return new LWWConflictResolver<SyncEntity>();
        });

        services.AddScoped<SyncEngine>(sp =>
        {
            var log = sp.GetRequiredService<IChangeLogStore>();
            var transport = sp.GetRequiredService<ISyncTransport>();
            var agentId = sp.GetRequiredService<IConfiguration>()["SyncFlow:AgentId"] ?? "unknown";
            var schemaManager = sp.GetService<ISchemaManager>();
            var dynamicMapper = sp.GetService<IDynamicEntityMapper>();
            var logger = sp.GetService<ILogger<SyncEngine>>();
            var exceptionClassifier = sp.GetService<IStorageExceptionClassifier>();
            return new SyncEngine(log, transport, agentId, sp, schemaManager, dynamicMapper, logger, exceptionClassifier);
        });

        services.AddHostedService<P2PBackgroundSyncWorker>();

        return services;
    }

    private sealed class DynamicSyncEntityConflictResolver : IConflictResolver<SyncEntity>
    {
        private readonly DynamicConflictResolver _inner;

        public DynamicSyncEntityConflictResolver(DynamicConflictResolver inner) => _inner = inner;

        public (SyncEntity? Result, ConflictResolutionAction Action) Resolve(SyncEntity? local, SyncEntity incoming)
        {
            if (local is null) return (incoming, ConflictResolutionAction.AcceptIncoming);
            var merged = _inner.Resolve(local, incoming);
            return (merged, ConflictResolutionAction.AutoResolved);
        }
    }
}