using System.Collections.Concurrent;
using System.Reflection;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.ChangeTracking;
using SyncFlow.Core.ConflictResolution;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Classes;
using SyncFlow.Core.SchemaManagement.Interfaces;
using SyncFlow.Core.Sync;
using Xunit;

namespace SyncFlow.Core.Tests;

public class ServerlessSyncTests
{
    [Fact]
    public async Task HandleIncomingAsync_InvalidJson_AddsValidationError_AndSkipsApply()
    {
        var sut = CreateSut(schemaValid: true, out var store);

        var incoming = NewEntity(payload: "{ invalid-json");

        var result = await sut.HandleIncomingAsync("agent-1", new[] { incoming }, ConflictMode.Auto);

        Assert.Single(result.ValidationErrors);
        Assert.Empty(result.Merged);
        Assert.Null(await store.GetByIdAsync(incoming.Id));
    }

    [Fact]
    public async Task HandleIncomingAsync_SchemaValidationFails_AddsValidationErrors_AndSkipsApply()
    {
        var sut = CreateSut(
            schemaValid: false,
            schemaErrors: new[] { "Field 'title' is required" },
            out var store);

        var incoming = NewEntity(payload: """{"title":""}""");

        var result = await sut.HandleIncomingAsync("agent-1", new[] { incoming }, ConflictMode.Auto);

        Assert.Single(result.ValidationErrors);
        Assert.Contains("Validation failed", result.ValidationErrors[0]);
        Assert.Null(await store.GetByIdAsync(incoming.Id));
    }

    [Fact]
    public async Task HandleIncomingAsync_ManualMode_NewEntity_GoesToConflictQueue_AndNotApplied()
    {
        var sut = CreateSut(schemaValid: true, out var store);

        var incoming = NewEntity(payload: """{"text":"hello"}""");

        var result = await sut.HandleIncomingAsync("agent-2", new[] { incoming }, ConflictMode.Manual);

        Assert.Single(result.Conflicts);
        Assert.Empty(result.Merged);
        Assert.Null(await store.GetByIdAsync(incoming.Id));
    }

    [Fact]
    public async Task HandleIncomingAsync_AutoMode_NewEntity_IsApplied()
    {
        var sut = CreateSut(schemaValid: true, out var store);

        var incoming = NewEntity(payload: """{"text":"hello"}""");

        var result = await sut.HandleIncomingAsync("agent-2", new[] { incoming }, ConflictMode.Auto);

        Assert.Single(result.Merged);
        var saved = await store.GetByIdAsync(incoming.Id);
        Assert.NotNull(saved);
        Assert.Equal(incoming.Payload, saved!.Payload);
    }

    [Fact]
    public async Task HandleIncomingAsync_AutoMode_Conflict_ResolvedAndApplied()
    {
        var sut = CreateSut(schemaValid: true, out var store);

        var id = Guid.NewGuid();

        await store.AddAsync(NewEntity(
            id: id,
            payload: """{"text":"old"}""",
            updatedAt: new DateTime(2026, 01, 01, 10, 00, 00, DateTimeKind.Utc)));

        var incoming = NewEntity(
            id: id,
            payload: """{"text":"new"}""",
            updatedAt: new DateTime(2026, 01, 01, 11, 00, 00, DateTimeKind.Utc));

        var result = await sut.HandleIncomingAsync("agent-3", new[] { incoming }, ConflictMode.Auto);

        Assert.Single(result.Merged);
        var saved = await store.GetByIdAsync(id);
        Assert.NotNull(saved);
        Assert.Equal("""{"text":"new"}""", saved!.Payload);
    }

    [Fact]
    public async Task ResolveManualAsync_WhenIncomingSelected_AppliesIncomingAndResolves()
    {
        var sut = CreateSut(schemaValid: true, out var store);

        var id = Guid.NewGuid();

        await store.AddAsync(NewEntity(
            id: id,
            payload: """{"text":"local"}""",
            updatedAt: new DateTime(2026, 01, 01, 10, 00, 00, DateTimeKind.Utc)));

        var incoming = NewEntity(
            id: id,
            payload: """{"text":"incoming"}""",
            updatedAt: new DateTime(2026, 01, 01, 11, 00, 00, DateTimeKind.Utc));

        var manualResult = await sut.HandleIncomingAsync("agent-4", new[] { incoming }, ConflictMode.Manual);
        Assert.Single(manualResult.Conflicts);

        var resolved = await sut.ResolveManualAsync("Note", id, useIncoming: true);

        Assert.True(resolved);
        var saved = await store.GetByIdAsync(id);
        Assert.NotNull(saved);
        Assert.Equal("""{"text":"incoming"}""", saved!.Payload);
    }

    private static ServerlessSync CreateSut(bool schemaValid, out InMemoryAdapter store)
        => CreateSut(schemaValid, Array.Empty<string>(), out store);

    private static ServerlessSync CreateSut(bool schemaValid, IEnumerable<string> schemaErrors, out InMemoryAdapter store)
    {
        var schemaManager = SchemaManagerProxy.Create(schemaValid, schemaErrors.ToArray());
        var resolver = new DynamicConflictResolver(new SchemaMigrationManager());
        var incomingLog = new IncomingLog();
        store = new InMemoryAdapter();

        return new ServerlessSync(schemaManager, resolver, incomingLog, store);
    }

    private static SyncEntity NewEntity(
        Guid? id = null,
        string payload = """{"text":"x"}""",
        DateTime? updatedAt = null)
        => new()
        {
            Id = id ?? Guid.NewGuid(),
            TypeName = "Note",
            SchemaVersion = 1,
            Payload = payload,
            UpdatedAt = updatedAt ?? DateTime.UtcNow,
            IsDeleted = false
        };

    private sealed class InMemoryAdapter : IEntityAdapter<SyncEntity>
    {
        private readonly ConcurrentDictionary<Guid, SyncEntity> _store = new();

        public Task<SyncEntity?> GetByIdAsync(Guid id)
            => Task.FromResult(_store.TryGetValue(id, out var e) ? e : null);

        public Task AddAsync(SyncEntity entity)
        {
            _store[entity.Id] = entity;
            return Task.CompletedTask;
        }

        public Task UpdateAsync(SyncEntity entity)
        {
            _store[entity.Id] = entity;
            return Task.CompletedTask;
        }

        public Task DeleteAsync(Guid id)
        {
            _store.TryRemove(id, out _);
            return Task.CompletedTask;
        }

        public Task<IEnumerable<SyncEntity>> GetAllAsync()
            => Task.FromResult(_store.Values.AsEnumerable());

        public Task<long> GetLastVersionAsync(Guid id)
        {
            if (_store.TryGetValue(id, out var e))
                return Task.FromResult((long)e.SchemaVersion);

            return Task.FromResult(0L);
        }
    }

    private class SchemaManagerProxy : DispatchProxy
    {
        public bool ValidateResult { get; set; } = true;
        public List<string> ValidateMessages { get; set; } = new();

        public static ISchemaManager Create(bool validateResult, params string[] messages)
        {
            var proxy = DispatchProxy.Create<ISchemaManager, SchemaManagerProxy>();
            var typed = (SchemaManagerProxy)(object)proxy;
            typed.ValidateResult = validateResult;
            typed.ValidateMessages = messages.ToList();
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (targetMethod is null)
                return null;

            if (targetMethod.Name == "TryValidate")
            {
                // Последний аргумент — out validationMessages
                if (args is { Length: >= 4 })
                    args[3] = ValidateMessages;

                return ValidateResult;
            }

            var returnType = targetMethod.ReturnType;

            if (returnType == typeof(void))
                return null;

            if (returnType.IsValueType)
                return Activator.CreateInstance(returnType);

            return null;
        }
    }
}