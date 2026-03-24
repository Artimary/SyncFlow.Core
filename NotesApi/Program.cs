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
builder.Services.AddSingleton<IChangeLogStore>(sp => new FileChangeLogStore(syncDataPath));

builder.Services.AddScoped<IEntityAdapter<Note>, EfGenericAdapter<Note>>();

builder.Services.AddScoped<ChangeTracker<Note>>(sp =>
{
    var store = sp.GetRequiredService<IChangeLogStore>();
    return new ChangeTracker<Note>(store, agentId);
});

builder.Services.AddSingleton<IConflictResolver<Note>, LWWConflictResolver<Note>>();

builder.Services.AddHttpClient<HttpTransport>();
builder.Services.AddScoped<ISyncTransport>(sp => sp.GetRequiredService<HttpTransport>());

builder.Services.AddScoped<SyncEngine<Note>>(sp =>
{
    var log = sp.GetRequiredService<IChangeLogStore>();
    var adapter = sp.GetRequiredService<IEntityAdapter<Note>>();
    var resolver = sp.GetRequiredService<IConflictResolver<Note>>();
    var transport = sp.GetRequiredService<ISyncTransport>();
    return new SyncEngine<Note>(log, adapter, resolver, transport, agentId);
});

builder.Services.AddSingleton<IncomingLog>();
builder.Services.AddScoped<ServerlessSync>();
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
        await context.Database.EnsureCreatedAsync();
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
        c.PreSerializeFilters.Add((swaggerDoc, httpReq) =>
        {
            swaggerDoc.Servers = new List<OpenApiServer>
            {
                new OpenApiServer
                {
                    Url = $"{httpReq.Scheme}://{httpReq.Host}",
                    Description = "Current server"
                }
            };
        });
    });

    app.UseSwaggerUI(c =>
    {
        c.SwaggerEndpoint("swagger/v1/swagger.json", "SyncFlow Notes API v1.0");
        c.RoutePrefix = "swagger";
        c.DocumentTitle = "SyncFlow Notes API Documentation";
        c.DefaultModelsExpandDepth(2);
        c.DefaultModelExpandDepth(2);
        c.DisplayOperationId();
        c.EnableFilter();
        c.ShowExtensions();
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