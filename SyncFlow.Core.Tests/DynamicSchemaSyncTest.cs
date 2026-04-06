using System.Collections;
using System.Reflection;
using System.Text.Json.Nodes;
using System.Runtime.CompilerServices;
using FluentAssertions;
using Moq;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.ChangeTracking;
using SyncFlow.Core.ConflictResolution;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Classes;
using SyncFlow.Core.Sync;
using Xunit;

namespace SyncFlow.Core.Tests;

public class DynamicSchemaSyncTests
{
    // public static dynamic Handle(this ServerlessSync sync, object request)
    // {
    //     var requestType = request.GetType();

    //     var method = typeof(ServerlessSync)
    //         .GetMethods(BindingFlags.Instance | BindingFlags.Public)
    //         .FirstOrDefault(m =>
    //             m.GetParameters().Length == 1 &&
    //             m.GetParameters()[0].ParameterType.IsAssignableFrom(requestType) &&
    //             (m.Name is "Process" or "Execute" or "Run" or "Sync" or "Apply" or "Handle"));

    //     if (method is null)
    //     {
    //         var available = string.Join(", ", typeof(ServerlessSync)
    //             .GetMethods(BindingFlags.Instance | BindingFlags.Public)
    //             .Select(m => m.Name)
    //             .Distinct()
    //             .OrderBy(x => x));

    //         throw new MissingMethodException(
    //             $"No compatible method found on ServerlessSync for request type '{requestType.Name}'. Available: {available}");
    //     }

    //     return method.Invoke(sync, new[] { request })!;
    // }
    
    private static ServerlessSync CreateSync(SchemaRegistry schema, SchemaMigrationManager migrations)
    {
        var resolver = new DynamicConflictResolver(migrations);
        var incomingLog = new IncomingLog();
        var mainStore = Mock.Of<IEntityAdapter<SyncEntity>>();
        return new ServerlessSync(schema, resolver, incomingLog, mainStore);
    }

    [Fact]
    public void AutoMode_Should_Migrate_And_Merge_When_VersionsDiffer()
    {
        // arrange
        var schema = new SchemaRegistry();
        schema.Register(new SchemaDefinition
        {
            TypeName = "Note",
            Version = 1,
            Fields = new()
            {
                ["Title"] = new() { Type = SchemaFieldType.String, IsRequired = true }
            }
        });
        schema.Register(new SchemaDefinition
        {
            TypeName = "Note",
            Version = 2,
            Fields = new()
            {
                ["Title"] = new() { Type = SchemaFieldType.String, IsRequired = true },
                ["Tags"]  = new() { Type = SchemaFieldType.String, IsArray = true, IsRequired = false }
            }
        });

        var migrations = new SchemaMigrationManager();
        migrations.RegisterStep("Note", 1, payload =>
        {
            payload["Tags"] = new JsonArray();
            return payload;
        });

        var resolver = new DynamicConflictResolver(migrations);
        var incomingLog = new IncomingLog();
        var sync = CreateSync(schema, migrations);

        var id = Guid.NewGuid();
        var local = new SyncEntity
        {
            Id = id,
            TypeName = "Note",
            SchemaVersion = 1,
            Payload = """{"Title":"Local"}""",
            UpdatedAt = DateTime.UtcNow.AddMinutes(-5)
        };

        var incoming = new SyncEntity
        {
            Id = id,
            TypeName = "Note",
            SchemaVersion = 2,
            Payload = """{"Title":"Incoming","Tags":["work"]}""",
            UpdatedAt = DateTime.UtcNow
        };

        // act
        var result = sync.Handle(new ServerlessSyncRequest(
            AgentId: "A1",
            LocalHead: [local],
            IncomingDelta: [incoming],
            ConflictMode: ConflictMode.Auto));

        // assert
        result.ValidationErrors.Should().BeEmpty();
        result.Conflicts.Should().BeEmpty();
        result.Merged.Should().HaveCount(1);

        var merged = result.Merged[0];
        merged.SchemaVersion.Should().Be(2);

        var payload = JsonNode.Parse(merged.Payload)!.AsObject();
        payload["Title"]!.GetValue<string>().Should().Be("Incoming");
        payload["Tags"]!.AsArray().Should().HaveCount(1);
    }

    [Fact]
    public void ManualMode_Should_Detect_Conflict_And_NotAutoMerge()
    {
        // arrange
        var schema = new SchemaRegistry();
        schema.Register(new SchemaDefinition
        {
            TypeName = "Task",
            Version = 1,
            Fields = new()
            {
                ["Name"] = new() { Type = SchemaFieldType.String, IsRequired = true }
            }
        });

        var migrations = new SchemaMigrationManager();
        var resolver = new DynamicConflictResolver(migrations);
        var incomingLog = new IncomingLog();
        var sync = CreateSync(schema, migrations);

        var id = Guid.NewGuid();
        var local = new SyncEntity
        {
            Id = id,
            TypeName = "Task",
            SchemaVersion = 1,
            Payload = """{"Name":"L"}""",
            UpdatedAt = DateTime.UtcNow.AddSeconds(-1)
        };
        var incoming = new SyncEntity
        {
            Id = id,
            TypeName = "Task",
            SchemaVersion = 1,
            Payload = """{"Name":"R"}""",
            UpdatedAt = DateTime.UtcNow
        };

        // act
        var result = sync.Handle(new ServerlessSyncRequest("A2", [local], [incoming], ConflictMode.Manual));

        // assert
        result.Merged.Should().BeEmpty();
        result.Conflicts.Should().ContainSingle();
    }

    [Fact]
    public void Should_Return_ValidationError_For_UnregisteredSchema()
    {
        // arrange
        var schema = new SchemaRegistry();
        var migrations = new SchemaMigrationManager();
        var resolver = new DynamicConflictResolver(migrations);
        var incomingLog = new IncomingLog();
        var sync = CreateSync(schema, migrations);

        var incoming = new SyncEntity
        {
            Id = Guid.NewGuid(),
            TypeName = "UnknownType",
            SchemaVersion = 1,
            Payload = """{"A":1}""",
            UpdatedAt = DateTime.UtcNow
        };

        // act
        var result = sync.Handle(new ServerlessSyncRequest("A3", [], [incoming], ConflictMode.Auto));

        // assert
        result.ValidationErrors.Should().NotBeEmpty();
        result.Merged.Should().BeEmpty();
    }

    [Fact]
    public void AutoMode_Should_Handle_MixedTypes_In_One_Delta()
    {
        var schema = new SchemaRegistry();
        schema.Register(new SchemaDefinition
        {
            TypeName = "Note",
            Version = 1,
            Fields = new() { ["Title"] = new() { Type = SchemaFieldType.String, IsRequired = true } }
        });
        schema.Register(new SchemaDefinition
        {
            TypeName = "CalendarEvent",
            Version = 1,
            Fields = new()
            {
                ["Name"] = new() { Type = SchemaFieldType.String, IsRequired = true },
                ["Date"] = new() { Type = SchemaFieldType.String, IsRequired = true }
            }
        });

        var migrations = new SchemaMigrationManager();
        var resolver = new DynamicConflictResolver(migrations);
        var incomingLog = new IncomingLog();

        var sync = CreateSync(schema, migrations);

        var incoming = new[]
        {
            new SyncEntity
            {
                Id = Guid.NewGuid(),
                TypeName = "Note",
                SchemaVersion = 1,
                Payload = """{"Title":"N1"}""",
                UpdatedAt = DateTime.UtcNow
            },
            new SyncEntity
            {
                Id = Guid.NewGuid(),
                TypeName = "CalendarEvent",
                SchemaVersion = 1,
                Payload = """{"Name":"Meeting","Date":"2026-03-31"}""",
                UpdatedAt = DateTime.UtcNow
            }
        };

        var result = sync.Handle(new ServerlessSyncRequest("A1", [], incoming, ConflictMode.Auto));

        result.ValidationErrors.Should().BeEmpty();
        result.Conflicts.Should().BeEmpty();
        result.Merged.Should().HaveCount(2);
    }
}

public sealed class CompatSyncResult
{
    public List<string> ValidationErrors { get; } = new();
    public List<object> Conflicts { get; } = new();
    public List<SyncEntity> Merged { get; } = new();
}

public static class ServerlessSyncCompatExtensions
{
    public static CompatSyncResult Handle(this ServerlessSync sync, object request)
    {
        var reqType = request.GetType();

        var method = typeof(ServerlessSync)
            .GetMethods(BindingFlags.Instance | BindingFlags.Public)
            .FirstOrDefault(m => m.Name == "HandleIncomingAsync" && m.GetParameters().Length == 4);

        if (method is null)
            throw new MissingMethodException("ServerlessSync.HandleIncomingAsync(agentId, delta, mode, ct) not found.");

        object? GetReqProp(string name) =>
            reqType.GetProperty(name, BindingFlags.Instance | BindingFlags.Public)?.GetValue(request);

        var agentId = GetReqProp("AgentId")?.ToString() ?? "test-agent";
        var delta = GetReqProp("IncomingDelta") as IEnumerable<SyncEntity> ?? Array.Empty<SyncEntity>();
        var mode = (ConflictMode)(GetReqProp("ConflictMode") ?? ConflictMode.Auto);

        var args = new object[] { agentId, delta, mode, CancellationToken.None };

        var invokeResult = method.Invoke(sync, args);
        object? rawResult = invokeResult;

        if (invokeResult is Task task)
        {
            task.GetAwaiter().GetResult();
            rawResult = task.GetType().GetProperty("Result")?.GetValue(task);
        }

        var normalized = new CompatSyncResult();
        if (rawResult is ServerlessSyncResponse response)
        {
            normalized.ValidationErrors.AddRange(response.ValidationErrors);
            normalized.Merged.AddRange(response.Merged);
            normalized.Conflicts.AddRange(response.Conflicts.Cast<object>());
        }

        return normalized;
    }

    private static void NormalizeResult(MethodInfo method, object? rawResult, CompatSyncResult target)
    {
        if (rawResult is null) return;

        // 1) Если это объект с нужными свойствами
        var t = rawResult.GetType();
        var pValidation = t.GetProperty("ValidationErrors");
        var pConflicts = t.GetProperty("Conflicts");
        var pMerged = t.GetProperty("Merged");

        if (pValidation is not null || pConflicts is not null || pMerged is not null)
        {
            AddValidation(target, pValidation?.GetValue(rawResult));
            AddConflicts(target, pConflicts?.GetValue(rawResult));
            AddMerged(target, pMerged?.GetValue(rawResult));
            return;
        }

        // 2) Если ValueTuple (ваш текущий случай)
        if (t.IsValueType && t.FullName?.StartsWith("System.ValueTuple") == true)
        {
            var tupleNames = method.ReturnParameter
                .GetCustomAttribute<TupleElementNamesAttribute>()?
                .TransformNames;

            var fields = t.GetFields(BindingFlags.Instance | BindingFlags.Public)
                          .OrderBy(f => f.Name)
                          .ToArray();

            for (int i = 0; i < fields.Length; i++)
            {
                var val = fields[i].GetValue(rawResult);
                var name = (tupleNames != null && i < tupleNames.Count ? tupleNames[i] : null)
                           ?? fields[i].Name;

                var ln = name.ToLowerInvariant();
                if (ln.Contains("validation")) { AddValidation(target, val); continue; }
                if (ln.Contains("conflict")) { AddConflicts(target, val); continue; }
                if (ln.Contains("merged") || ln.Contains("applied")) { AddMerged(target, val); continue; }

                // heuristic fallback
                AddValidation(target, val);
                AddMerged(target, val);
                AddConflicts(target, val);
            }
        }
    }

    private static void AddValidation(CompatSyncResult target, object? val)
    {
        if (val is null) return;
        if (val is string s) { target.ValidationErrors.Add(s); return; }
        if (val is IEnumerable<string> es) { target.ValidationErrors.AddRange(es); }
    }

    private static void AddConflicts(CompatSyncResult target, object? val)
    {
        if (val is null || val is string) return;
        if (val is IEnumerable e)
        {
            foreach (var x in e) if (x is not null) target.Conflicts.Add(x);
        }
    }

    private static void AddMerged(CompatSyncResult target, object? val)
    {
        if (val is null || val is string) return;
        if (val is IEnumerable<SyncEntity> entities) target.Merged.AddRange(entities);
    }
}