using System.Reflection;
using Microsoft.EntityFrameworkCore;
using Microsoft.OpenApi.Models;
using NotesApi.Data;
using NotesApi.Models;
using NotesApi.Services;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.ChangeTracking;
using SyncFlow.Core.Providers;
using SyncFlow.Core.ConflictResolution;
using SyncFlow.Core.Sync;
using SyncFlow.Core.SchemaManagement.Interfaces;
using SyncFlow.Core.SchemaManagement.Classes;
using SyncFlow.Core.Models;
using System.Text.Json;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddCors(options =>
{
    options.AddPolicy("AllowAll", policy =>
    {
        policy.AllowAnyOrigin()
              .AllowAnyMethod()
              .AllowAnyHeader();
    });
});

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
            new string[] { }
        }
    });

    // Загрузка XML-комментариев
    try
    {
        var xmlFile = $"{Assembly.GetExecutingAssembly().GetName().Name}.xml";
        var xmlPath = Path.Combine(AppContext.BaseDirectory, xmlFile);

        if (File.Exists(xmlPath))
        {
            c.IncludeXmlComments(xmlPath);
        }
    }
    catch (Exception ex)
    {
        Console.WriteLine($"Error loading XML documentation: {ex.Message}");
    }

    // Группировка по тегам
    c.TagActionsBy(api =>
    {
        if (api.ActionDescriptor is Microsoft.AspNetCore.Mvc.Controllers.ControllerActionDescriptor controllerActionDescriptor)
        {
            return new[] { controllerActionDescriptor.ControllerName.Replace("Controller", "") };
        }
        return new[] { "Ungrouped" };
    });

    c.DocInclusionPredicate((name, api) => true);
});

builder.Services.AddDbContext<AppDbContext>(options =>
    options.UseNpgsql(builder.Configuration.GetConnectionString("DefaultConnection")));

builder.Services.AddScoped<INoteService, NoteService>();

// --- ИНТЕГРАЦИЯ SYNCFLOW ---
string agentId = builder.Configuration["SyncFlow:AgentId"] ?? "agent-1";
string syncDataPath = Path.Combine(Directory.GetCurrentDirectory(), "SyncData", "changes.ndjson");
if (!Directory.Exists(Path.GetDirectoryName(syncDataPath)))
    Directory.CreateDirectory(Path.GetDirectoryName(syncDataPath)!);

// Гарантируем, что файл существует и имеет корректный JSON-массив по умолчанию
if (!File.Exists(syncDataPath))
{
    File.WriteAllText(syncDataPath, "[]");
}

builder.Services.AddSingleton<IChangeLogStore>(sp =>
{
    try
    {
        return new FileChangeLogStore(syncDataPath);
    }
    catch (JsonException)
    {
        var backupPath = $"{syncDataPath}.broken.{DateTime.UtcNow:yyyyMMddHHmmss}.bak";
        File.Copy(syncDataPath, backupPath, overwrite: true);
        File.WriteAllText(syncDataPath, "[]");
        return new FileChangeLogStore(syncDataPath);
    }
});
builder.Services.AddScoped<IEntityAdapter<Note>, EfGenericAdapter<Note>>();
// Регистрируем fallback-адаптер для базовых SyncEntity
// Если GenericAdapter поддерживает SyncEntity напрямую (и он есть в DbContext), используйте его.
// Иначе можно временно отдавать null или заглушку, если ServerlessSync это позволяет:
builder.Services.AddScoped<IEntityAdapter<SyncEntity>>(sp => 
    new EfGenericAdapter<SyncEntity>(sp.GetRequiredService<AppDbContext>()));

// Для ServerlessSync требуются эти зависимости:
builder.Services.AddSingleton<ISchemaManager, SchemaRegistry>(); 

// Для ServerlessSync требуются эти зависимости:
builder.Services.AddSingleton<ISchemaManager, SchemaRegistry>(); 
builder.Services.AddSingleton<SchemaMigrationManager>();
builder.Services.AddSingleton<DynamicConflictResolver>();

builder.Services.AddScoped<ChangeTracker>(sp =>
{
    var store = sp.GetRequiredService<IChangeLogStore>();
    return new ChangeTracker(store); 
});

// builder.Services.AddSingleton<IConflictResolver<Note>>(sp => 
//     (IConflictResolver<Note>)(object)new LWWConflictResolver());\
builder.Services.AddScoped<IConflictResolver<SyncEntity>, LWWConflictResolver>();
builder.Services.AddScoped<IConflictResolver<Note>, NoteConflictResolverAdapter>();

builder.Services.AddHttpClient<HttpTransport>();
builder.Services.AddScoped<ISyncTransport>(sp => sp.GetRequiredService<HttpTransport>());

// Исправление: явно передаем параметры (string agentId), которые контейнер не может разрешить сам
builder.Services.AddScoped<SyncEngine<Note>>(sp => 
    ActivatorUtilities.CreateInstance<SyncEngine<Note>>(sp, agentId));

builder.Services.AddSingleton<IncomingLog>();

// Регистрируем ServerlessSync (если он требует IEntityAdapter<SyncEntity>, можно добавить нужный каст в фабрику, 
// если он резолвится сам, то ActivatorUtilities поможет)
builder.Services.AddScoped<ServerlessSync>(sp => 
    ActivatorUtilities.CreateInstance<ServerlessSync>(sp));

// --- КОНЕЦ ИНТЕГРАЦИИ SYNCFLOW ---

var app = builder.Build();

// ===== АВТОМАТИЧЕСКОЕ СОЗДАНИЕ СХЕМЫ БД =====
Console.WriteLine("=== Starting database initialization ===");
using (var scope = app.Services.CreateScope())
{
    var services = scope.ServiceProvider;
    try
    {
        var context = services.GetRequiredService<AppDbContext>();

        Console.WriteLine($"Connection string: {context.Database.GetConnectionString()}");
        Console.WriteLine("Testing database connection...");

        var canConnect = await context.Database.CanConnectAsync();
        Console.WriteLine($"Can connect to database: {canConnect}");

        if (!canConnect)
        {
            Console.WriteLine("ERROR: Cannot connect to database!");
            throw new Exception("Database connection failed");
        }

        Console.WriteLine("Ensuring database is created...");
        await context.Database.MigrateAsync();
        Console.WriteLine("✓ Database initialized successfully!");
    }
    catch (Exception ex)
    {
        Console.WriteLine($"ERROR during database initialization: {ex.Message}");
        Console.WriteLine($"Stack trace: {ex.StackTrace}");
        throw;
    }
}
Console.WriteLine("=== Database initialization completed ===");

if (app.Environment.IsDevelopment())
{
    app.UseSwagger(c =>
    {
        c.RouteTemplate = "swagger/{documentName}/swagger.json";
    });

    app.UseSwaggerUI(c =>
    {
        c.RoutePrefix = "swagger";
        c.SwaggerEndpoint("/swagger/v1/swagger.json", "SyncFlow Notes API v1.0");
    });
}

// Health check
app.MapGet("/health", async (AppDbContext db) =>
    new
    {
        status = "healthy",
        database = await db.Database.CanConnectAsync() ? "connected" : "disconnected",
        timestamp = DateTime.UtcNow
    })
    .Produces<object>(StatusCodes.Status200OK)
    .WithName("Health Check")
    .WithOpenApi();

app.MapGet("/api/agent-info", (IConfiguration config) =>
    new
    {
        agentId = config["SyncFlow:AgentId"] ?? "unknown",
        peers = config.GetSection("SyncFlow:Peers").Get<List<string>>() ?? new(),
        timestamp = DateTime.UtcNow
    })
    .Produces<object>(StatusCodes.Status200OK)
    .WithName("Agent Info")
    .WithOpenApi();

app.MapControllers();

app.UseCors("AllowAll");

Console.WriteLine($"Agent ID: {agentId}");
Console.WriteLine($"Starting on http://+:8080");

app.Run();