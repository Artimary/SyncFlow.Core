using System.Reflection;
using System.Data.Common;
using Npgsql;
using Microsoft.EntityFrameworkCore;
using Microsoft.OpenApi.Models;
using NotesApi.Data;
using NotesApi.Models;
using NotesApi.Services;
using SyncFlow.Core;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Transport;

var builder = WebApplication.CreateBuilder(args);

// --- ensure stable AgentId (persist to disk if not configured) ---
var configuredAgentId = builder.Configuration["SyncFlow:AgentId"];
if (string.IsNullOrWhiteSpace(configuredAgentId))
{
    var idFile = Path.Combine(builder.Environment.ContentRootPath, ".syncflow-agent-id");
    try
    {
        if (File.Exists(idFile))
        {
            configuredAgentId = File.ReadAllText(idFile).Trim();
        }
        else
        {
            configuredAgentId = Guid.NewGuid().ToString();
            File.WriteAllText(idFile, configuredAgentId);
        }

        // set into configuration so later consumers reading IConfiguration see the value
        builder.Configuration["SyncFlow:AgentId"] = configuredAgentId;
        Console.WriteLine($"[Init] Using SyncFlow:AgentId={configuredAgentId}");
    }
    catch (Exception ex)
    {
        Console.WriteLine($"[Init] Failed to persist agent id: {ex.Message}");
    }
}

// --- validate peers configuration early and warn about invalid entries ---
try
{
    var rawPeers = builder.Configuration.GetSection("SyncFlow:Peers").Get<List<string>>() ?? new List<string>();
    var validPeers = new List<string>();
    foreach (var p in rawPeers)
    {
        if (Uri.TryCreate(p, UriKind.Absolute, out var _))
            validPeers.Add(p);
        else
            Console.WriteLine($"[Init] Warning: invalid SyncFlow:Peers entry skipped: '{p}'");
    }

    // if none valid, keep configured list as-is; otherwise overwrite with validated list
    if (validPeers.Count > 0)
        builder.Configuration["SyncFlow:Peers"] = string.Join(';', validPeers);
}
catch { /* non-fatal */ }

builder.Services.AddCors(options =>
{
    options.AddPolicy("AllowAll", policy =>
        policy.AllowAnyOrigin()
              .AllowAnyMethod()
              .AllowAnyHeader());
});

builder.WebHost.UseUrls("http://+:8080");

builder.Services.AddControllers();
builder.Services.AddEndpointsApiExplorer();

builder.Services.AddSwaggerGen(c =>
{
    c.SwaggerDoc("v1", new OpenApiInfo
    {
        Title = "SyncFlow Notes API",
        Version = "v1.0.0",
        Description = "Distributed notes synchronization system with conflict resolution",
        Contact = new OpenApiContact
        {
            Name = "SyncFlow Team",
            Email = "dev@syncflow.local",
            Url = new Uri("https://github.com/syncflow")
        },
        License = new OpenApiLicense
        {
            Name = "MIT",
            Url = new Uri("https://opensource.org/licenses/MIT")
        }
    });

    c.AddSecurityDefinition("Bearer", new OpenApiSecurityScheme
    {
        Type = SecuritySchemeType.Http,
        Scheme = "bearer",
        BearerFormat = "JWT",
        Description = "JWT Authorization header using the Bearer scheme."
    });

    c.AddSecurityRequirement(new OpenApiSecurityRequirement
    {
        {
            new OpenApiSecurityScheme
            {
                Reference = new OpenApiReference
                {
                    Type = ReferenceType.SecurityScheme,
                    Id = "Bearer"
                }
            },
            Array.Empty<string>()
        }
    });

    try
    {
        var xmlFile = $"{Assembly.GetExecutingAssembly().GetName().Name}.xml";
        var xmlPath = Path.Combine(AppContext.BaseDirectory, xmlFile);
        if (File.Exists(xmlPath))
            c.IncludeXmlComments(xmlPath);
    }
    catch { }

    c.TagActionsBy(api =>
    {
        if (api.ActionDescriptor is Microsoft.AspNetCore.Mvc.Controllers.ControllerActionDescriptor cad)
            return new[] { cad.ControllerName.Replace("Controller", "") };

        return new[] { "Ungrouped" };
    });

    c.DocInclusionPredicate((_, _) => true);
});

builder.Services.AddDbContext<AppDbContext>(options =>
    options.UseNpgsql(builder.Configuration.GetConnectionString("DefaultConnection")));

var syncEnabled = builder.Configuration.GetValue<bool>("SyncFlow:Enabled");

if (syncEnabled)
{
    builder.Services.AddScoped<IEntityAdapter<Note>, EfGenericAdapter<Note>>();
    builder.Services.AddScoped<IEntityAdapter<Resident>, EfGenericAdapter<Resident>>();

    builder.Services.AddSyncFlow(builder.Configuration);

    builder.Services.AddScoped<INoteService, NoteService>();
    builder.Services.AddScoped<IResidentService, SyncResidentService>();
}
else
{
    builder.Services.AddScoped<INoteService, EfNoteService>();
    builder.Services.AddScoped<IResidentService, EfResidentService>();
}

var app = builder.Build();

await InitializeDatabaseAsync(app, builder.Configuration);

static async Task InitializeDatabaseAsync(WebApplication app, IConfiguration config)
{
    var targetConnString = config.GetConnectionString("DefaultConnection");
    if (string.IsNullOrWhiteSpace(targetConnString))
        throw new InvalidOperationException("Connection string 'DefaultConnection' is not configured.");

    var targetBuilder = new NpgsqlConnectionStringBuilder(targetConnString);
    var targetDbName = targetBuilder.Database;

    if (string.IsNullOrWhiteSpace(targetDbName))
        throw new InvalidOperationException("Target database name is empty.");

    var adminBuilder = new NpgsqlConnectionStringBuilder(targetConnString)
    {
        Database = "postgres"
    };

    const int maxAttempts = 10;
    var delay = TimeSpan.FromSeconds(2);
    var resetDb = config.GetValue<bool>("SyncFlow:ResetDatabaseOnStartup");

    for (var attempt = 1; attempt <= maxAttempts; attempt++)
    {
        try
        {
            await using var adminConn = new NpgsqlConnection(adminBuilder.ConnectionString);
            await adminConn.OpenAsync();

            if (resetDb)
            {
                // terminate active sessions before drop
                await using (var terminateCmd = new NpgsqlCommand($@"
                    SELECT pg_terminate_backend(pid)
                    FROM pg_stat_activity
                    WHERE datname = @db AND pid <> pg_backend_pid();", adminConn))
                {
                    terminateCmd.Parameters.AddWithValue("db", targetDbName);
                    await terminateCmd.ExecuteNonQueryAsync();
                }

                await using (var dropCmd = new NpgsqlCommand($@"DROP DATABASE IF EXISTS ""{targetDbName}"";", adminConn))
                {
                    await dropCmd.ExecuteNonQueryAsync();
                }
            }

            // create DB if missing
            await using (var existsCmd = new NpgsqlCommand(
                "SELECT 1 FROM pg_database WHERE datname = @db;", adminConn))
            {
                existsCmd.Parameters.AddWithValue("db", targetDbName);
                var exists = await existsCmd.ExecuteScalarAsync();

                if (exists is null)
                {
                    await using var createCmd = new NpgsqlCommand($@"CREATE DATABASE ""{targetDbName}"";", adminConn);
                    await createCmd.ExecuteNonQueryAsync();
                }
            }

            await using var appConn = new NpgsqlConnection(targetConnString);
            await appConn.OpenAsync();

            var options = new DbContextOptionsBuilder<AppDbContext>()
                .UseNpgsql(appConn)
                .Options;

            await using var db = new AppDbContext(options);
            await db.Database.MigrateAsync();

            return;
        }
        catch (Exception ex) when (attempt < maxAttempts)
        {
            Console.WriteLine($"[InitDB] Attempt {attempt}/{maxAttempts} failed: {ex.Message}. Retrying in {delay.TotalSeconds}s...");
            await Task.Delay(delay);
        }
    }

    throw new InvalidOperationException("Database initialization failed after retries.");
}

// static async Task<bool> HasMigrationHistoryAsync(AppDbContext context)
// {
//     var conn = context.Database.GetDbConnection();
//     var shouldClose = conn.State != System.Data.ConnectionState.Open;

//     try
//     {
//         if (shouldClose)
//             await conn.OpenAsync();

//         await using var cmd = conn.CreateCommand();
//         cmd.CommandText = """
//             SELECT EXISTS (
//                 SELECT 1 FROM information_schema.tables 
//                 WHERE table_name = '__EFMigrationsHistory'
//             );
//             """;

//         var result = await cmd.ExecuteScalarAsync();
//         return result is true;
//     }
//     catch
//     {
//         return false;
//     }
//     finally
//     {
//         if (shouldClose && conn.State == System.Data.ConnectionState.Open)
//             await conn.CloseAsync();
//     }
// }

// using (var scope = app.Services.CreateScope())
// {
//     var context = scope.ServiceProvider.GetRequiredService<AppDbContext>();
//     var resetDb = builder.Configuration.GetValue<bool>("SyncFlow:ResetDatabaseOnStartup");

//     if (!await context.Database.CanConnectAsync())
//         throw new InvalidOperationException("Database connection failed.");

//     try
//     {
//         if (resetDb)
//         {
//             await context.Database.EnsureDeletedAsync();
//             await context.Database.MigrateAsync();
//         }
//         else
//         {
//             await context.Database.MigrateAsync();
//         }
//     }
//     catch (PostgresException ex) when (
//         ex.SqlState == "42P01" || // relation does not exist
//         ex.Message.Contains("__EFMigrationsHistory", StringComparison.OrdinalIgnoreCase))
//     {
//         throw new InvalidOperationException(
//             "Database schema is out of sync with EF migrations. " +
//             "Remove the Docker volume or set SyncFlow:ResetDatabaseOnStartup=true.",
//             ex);
//     }
// }

if (app.Environment.IsDevelopment())
{
    app.UseSwagger(c => c.RouteTemplate = "swagger/{documentName}/swagger.json");
    app.UseSwaggerUI(c =>
    {
        c.RoutePrefix = "swagger";
        c.SwaggerEndpoint("/swagger/v1/swagger.json", "SyncFlow Notes API v1.0");
    });
}

app.UseCors("AllowAll");

app.MapGet("/health", async (AppDbContext db) =>
    new
    {
        status = "healthy",
        database = await db.Database.CanConnectAsync() ? "connected" : "disconnected",
        timestamp = DateTime.UtcNow
    });

app.MapGet("/api/agent-info", (IConfiguration config) =>
    new
    {
        agentId = config["SyncFlow:AgentId"] ?? "unknown",
        peers = config.GetSection("SyncFlow:Peers").Get<List<string>>() ?? new(),
        timestamp = DateTime.UtcNow
    });

app.MapControllers();

if (syncEnabled)
{
    app.MapSyncFlowEndpoints();
}

app.Run();
