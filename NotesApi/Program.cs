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
    using var scope = app.Services.CreateScope();
    var context = scope.ServiceProvider.GetRequiredService<AppDbContext>();

    for (var attempt = 1; attempt <= 10; attempt++)
    {
        try
        {
            if (!await context.Database.CanConnectAsync())
                throw new InvalidOperationException("Database connection failed.");

            // Acquire advisory lock
            await context.Database.ExecuteSqlRawAsync("SELECT pg_advisory_lock(12345);");

            try
            {
                var hasMigrationHistory = await HasMigrationHistoryAsync(context);
                var resetDb = config.GetValue<bool>("SyncFlow:ResetDatabaseOnStartup");

                if (resetDb || !hasMigrationHistory)
                {
                    await context.Database.EnsureDeletedAsync();
                    await context.Database.MigrateAsync();
                }
                else
                {
                    await context.Database.MigrateAsync();
                }

                return;
            }
            finally
            {
                // ВАЖНО: убедиться, что unlock выполнится
                try
                {
                    await context.Database.ExecuteSqlRawAsync("SELECT pg_advisory_unlock(12345);");
                }
                catch
                {
                    // Log if needed, но не прерывать процесс
                    System.Console.WriteLine("[InitDB] Failed to release advisory lock, but proceeding.");
                }
            }
        }
        catch (Exception ex) when (attempt < 10)
        {
            System.Console.WriteLine($"[InitDB] Attempt {attempt}/10 failed: {ex.Message}. Retrying in 2 seconds...");
            await Task.Delay(TimeSpan.FromSeconds(2));
        }
    }

    throw new InvalidOperationException("Database initialization failed after retries.");
}

static async Task<bool> HasMigrationHistoryAsync(AppDbContext context)
{
    var conn = context.Database.GetDbConnection();
    var shouldClose = conn.State != System.Data.ConnectionState.Open;

    try
    {
        if (shouldClose)
            await conn.OpenAsync();

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT EXISTS (
                SELECT 1 FROM information_schema.tables 
                WHERE table_name = '__EFMigrationsHistory'
            );
            """;

        var result = await cmd.ExecuteScalarAsync();
        return result is true;
    }
    catch
    {
        return false;
    }
    finally
    {
        if (shouldClose && conn.State == System.Data.ConnectionState.Open)
            await conn.CloseAsync();
    }
}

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
