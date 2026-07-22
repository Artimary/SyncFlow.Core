using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Jobs;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using NotesApi.Data;
using NotesApi.Models;
using NotesApi.Services;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.ConflictResolution;
using SyncFlow.Core.Models;
using SyncFlow.Core.Providers;
using SyncFlow.Core.SchemaManagement.Classes;
using SyncFlow.Core.SchemaManagement.Interfaces;
using SyncFlow.Core.Sync;

namespace SyncFlow.Core.Benchmarks;

[MemoryDiagnoser]
[SimpleJob(RuntimeMoniker.Net90)]
public class ResidentInsertBench
{
    [Params(10_000)]
    public int Count { get; set; }

    private ServiceProvider _baselineProvider = default!;
    private ServiceProvider _syncProvider = default!;
    private string _connectionString = string.Empty;
    private string _syncDataRoot = string.Empty;
    private IReadOnlyCollection<Resident> _rows = Array.Empty<Resident>();

    [GlobalSetup]
    public async Task GlobalSetup()
    {
        _connectionString =
            Environment.GetEnvironmentVariable("POSTGRES_BENCH_CONNECTION")
            ?? Environment.GetEnvironmentVariable("ConnectionStrings__DefaultConnection")
            ?? "Host=localhost;Port=5432;Database=notesdb_bench;Username=postgres;Password=your_strong_password;";

        _syncDataRoot = Path.Combine(Path.GetTempPath(), "SyncFlow.Benchmarks", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_syncDataRoot);

        _rows = Enumerable.Range(1, Count)
            .Select(i => new Resident
            {
                Id = Guid.NewGuid(),
                FullName = $"Resident {i}",
                Address = $"Address {i}"
            })
            .ToArray();

        await using (var db = CreateDbContext())
        {
            await db.Database.MigrateAsync();
            await db.Database.ExecuteSqlRawAsync("""
                TRUNCATE TABLE "Residents", "NoteVersions", "Notes" CASCADE;
                """);
        }

        _baselineProvider = BuildBaselineProvider();
        _syncProvider = BuildSyncProvider();
    }

    [Benchmark(Baseline = true)]
    public async Task EfCore_Insert_10k()
    {
        using var scope = _baselineProvider.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

        await ResetAsync(db);

        var service = scope.ServiceProvider.GetRequiredService<IResidentService>();
        await service.BulkInsertAsync(_rows);
    }

    [Benchmark]
    public async Task SyncFlow_Insert_10k()
    {
        using var scope = _syncProvider.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

        await ResetAsync(db);

        var service = scope.ServiceProvider.GetRequiredService<IResidentService>();
        await service.BulkInsertAsync(_rows);
    }

    [GlobalCleanup]
    public void GlobalCleanup()
    {
        _baselineProvider.Dispose();
        _syncProvider.Dispose();

        if (Directory.Exists(_syncDataRoot))
            Directory.Delete(_syncDataRoot, recursive: true);
    }

    private ServiceProvider BuildBaselineProvider()
    {
        var services = new ServiceCollection();

        services.AddDbContext<AppDbContext>(options =>
            options.UseNpgsql(_connectionString));

        services.AddScoped<IResidentService, EfResidentService>();

        return services.BuildServiceProvider(validateScopes: true);
    }

    private ServiceProvider BuildSyncProvider()
    {
        var services = new ServiceCollection();

        services.AddLogging();

        services.AddDbContext<AppDbContext>(options =>
            options.UseNpgsql(_connectionString));

        services.AddSingleton<IDynamicEntityMapper, DynamicEntityMapper>();
        services.AddSingleton<ISchemaManager>(_ =>
        {
            var schema = new SchemaRegistry();
            schema.Register<Resident>(1);
            return schema;
        });

        services.AddScoped<IChangeLogStore>(_ =>
        {
            var filePath = Path.Combine(_syncDataRoot, $"{Guid.NewGuid():N}.ndjson");
            return new FileChangeLogStore(filePath);
        });

        services.AddScoped<IEntityAdapter<Resident>, EfGenericAdapter<Resident>>();
        services.AddScoped<IConflictResolver<SyncEntity>, LWWConflictResolver<SyncEntity>>();
        services.AddScoped(typeof(ISyncCommandRepository<>), typeof(SyncRepository<>));
        services.AddScoped<IResidentService, SyncResidentService>();

        return services.BuildServiceProvider(validateScopes: true);
    }

    private AppDbContext CreateDbContext()
    {
        var options = new DbContextOptionsBuilder<AppDbContext>()
            .UseNpgsql(_connectionString)
            .Options;

        return new AppDbContext(options);
    }

    private static async Task ResetAsync(AppDbContext db)
    {
        await db.Database.ExecuteSqlRawAsync("""TRUNCATE TABLE "Residents";""");
        db.ChangeTracker.Clear();
    }
}