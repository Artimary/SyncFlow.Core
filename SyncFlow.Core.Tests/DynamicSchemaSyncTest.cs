using System.Text.Json.Nodes;
using FluentAssertions;
using SyncFlow.Core.ChangeTracking;
using SyncFlow.Core.ConflictResolution;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Classes;
using SyncFlow.Core.Sync;
using Xunit;

namespace SyncFlow.Core.Tests;

public class DynamicSchemaSyncTests
{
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
        var incomingLog = new IncomingLogStore();
        var sync = new ServerlessSync(schema, migrations, resolver, incomingLog);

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
        var incomingLog = new IncomingLogStore();
        var sync = new ServerlessSync(schema, migrations, resolver, incomingLog);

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
        var incomingLog = new IncomingLogStore();
        var sync = new ServerlessSync(schema, migrations, resolver, incomingLog);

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
}