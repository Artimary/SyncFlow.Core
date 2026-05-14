using System.Text.Json;
using FluentAssertions;
using SyncFlow.Core.ConflictResolution;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Classes;
using Xunit;

namespace SyncFlow.Core.Tests;

public sealed class DynamicConflictResolverTests
{
    [Fact]
    public void Resolve_Should_Merge_V2_Local_And_V1_Offline_Edit_Using_Lww()
    {
        var migrationManager = CreateMigrationManager();
        var resolver = new DynamicConflictResolver(migrationManager);

        var now = DateTime.UtcNow;

        var local = new SyncEntity
        {
            Id = Guid.NewGuid(),
            TypeName = "TaskItem",
            SchemaVersion = 2,
            PayloadUtf8 = TestPayloads.Utf8("""{"Title":"Old Title","Priority":"High"}"""),
            UpdatedAt = now.AddMinutes(-10),
            IsDeleted = false
        };

        var incoming = new SyncEntity
        {
            Id = local.Id,
            TypeName = "TaskItem",
            SchemaVersion = 1,
            PayloadUtf8 = TestPayloads.Utf8("""{"Title":"New Title"}"""),
            UpdatedAt = now,
            IsDeleted = false
        };

        var resolved = resolver.Resolve(local, incoming);

        resolved.Should().NotBeNull();
        resolved.Id.Should().Be(local.Id);
        resolved.TypeName.Should().Be("TaskItem");
        resolved.SchemaVersion.Should().Be(2);
        resolved.IsDeleted.Should().BeFalse();
        resolved.UpdatedAt.Should().Be(incoming.UpdatedAt);

        var payload = ReadPayload(resolved);
        payload["Title"].GetString().Should().Be("New Title");
        payload["Priority"].GetString().Should().Be("High");
    }

    [Fact]
    public void Resolve_Should_Keep_Local_Value_When_Incoming_Is_Older()
    {
        var migrationManager = CreateMigrationManager();
        var resolver = new DynamicConflictResolver(migrationManager);

        var now = DateTime.UtcNow;

        var local = new SyncEntity
        {
            Id = Guid.NewGuid(),
            TypeName = "TaskItem",
            SchemaVersion = 2,
            PayloadUtf8 = TestPayloads.Utf8("""{"Title":"Fresh Local Title","Priority":"High"}"""),
            UpdatedAt = now,
            IsDeleted = false
        };

        var incoming = new SyncEntity
        {
            Id = local.Id,
            TypeName = "TaskItem",
            SchemaVersion = 1,
            PayloadUtf8 = TestPayloads.Utf8("""{"Title":"Stale Incoming Title"}"""),
            UpdatedAt = now.AddMinutes(-5),
            IsDeleted = false
        };

        var resolved = resolver.Resolve(local, incoming);

        resolved.Should().NotBeNull();
        resolved.SchemaVersion.Should().Be(2);
        resolved.UpdatedAt.Should().Be(local.UpdatedAt);

        var payload = ReadPayload(resolved);
        payload["Title"].GetString().Should().Be("Fresh Local Title");
        payload["Priority"].GetString().Should().Be("High");
    }

    [Fact]
    public void Resolve_IncomingTombstoneOlderThanLocalUpdate_ShouldNotDelete()
    {
        var migrationManager = CreateMigrationManager();
        var resolver = new DynamicConflictResolver(migrationManager);

        var now = DateTime.UtcNow;

        var local = new SyncEntity
        {
            Id = Guid.NewGuid(),
            TypeName = "TaskItem",
            SchemaVersion = 2,
            PayloadUtf8 = TestPayloads.Utf8("""{"Title":"Local","Priority":"High"}"""),
            UpdatedAt = now,
            IsDeleted = false
        };

        var incoming = new SyncEntity
        {
            Id = local.Id,
            TypeName = "TaskItem",
            SchemaVersion = 2,
            PayloadUtf8 = TestPayloads.Utf8("""{}"""),
            UpdatedAt = now.AddMinutes(-5),
            IsDeleted = true
        };

        var resolved = resolver.Resolve(local, incoming);

        resolved.Should().NotBeNull();
        resolved.IsDeleted.Should().BeFalse();
        resolved.UpdatedAt.Should().Be(local.UpdatedAt);
    }

    [Fact]
    public void Resolve_Should_Throw_When_Entity_Type_Or_Id_Differs()
    {
        var migrationManager = CreateMigrationManager();
        var resolver = new DynamicConflictResolver(migrationManager);

        var local = new SyncEntity
        {
            Id = Guid.NewGuid(),
            TypeName = "TaskItem",
            SchemaVersion = 2,
            PayloadUtf8 = TestPayloads.Utf8("""{"Title":"A","Priority":"High"}"""),
            UpdatedAt = DateTime.UtcNow
        };

        var incoming = new SyncEntity
        {
            Id = Guid.NewGuid(),
            TypeName = "TaskItem",
            SchemaVersion = 1,
            PayloadUtf8 = TestPayloads.Utf8("""{"Title":"B"}"""),
            UpdatedAt = DateTime.UtcNow
        };

        Action act = () => resolver.Resolve(local, incoming);

        act.Should().Throw<InvalidOperationException>()
            .WithMessage("*same entity id/type*");
    }

    [Fact]
    public void Resolve_IncomingDeleteNewerThanLocalUpdate_ShouldWinAndDelete()
    {
        var migrationManager = CreateMigrationManager();
        var resolver = new DynamicConflictResolver(migrationManager);

        var now = DateTime.UtcNow;

        var local = new SyncEntity
        {
            Id = Guid.NewGuid(),
            TypeName = "TaskItem",
            SchemaVersion = 2,
            PayloadUtf8 = TestPayloads.Utf8("""{"Title":"Local","Priority":"High"}"""),
            UpdatedAt = now.AddMinutes(-5),
            IsDeleted = false
        };

        var incoming = new SyncEntity
        {
            Id = local.Id,
            TypeName = "TaskItem",
            SchemaVersion = 1,
            PayloadUtf8 = TestPayloads.Utf8("""{}"""),
            UpdatedAt = now,
            IsDeleted = true
        };

        var resolved = resolver.Resolve(local, incoming);

        resolved.Should().NotBeNull();
        resolved.IsDeleted.Should().BeTrue();
        resolved.UpdatedAt.Should().Be(incoming.UpdatedAt);
        resolved.SchemaVersion.Should().Be(2);
    }

    [Fact]
    public void Resolve_WhenSchemaVersionsDiffer_ShouldUpgradeToMaxVersion()
    {
        var migrationManager = CreateMigrationManager();
        var resolver = new DynamicConflictResolver(migrationManager);

        var now = DateTime.UtcNow;

        var local = new SyncEntity
        {
            Id = Guid.NewGuid(),
            TypeName = "TaskItem",
            SchemaVersion = 2,
            PayloadUtf8 = TestPayloads.Utf8("""{"Title":"Local","Priority":"High"}"""),
            UpdatedAt = now.AddMinutes(-10),
            IsDeleted = false
        };

        var incoming = new SyncEntity
        {
            Id = local.Id,
            TypeName = "TaskItem",
            SchemaVersion = 1,
            PayloadUtf8 = TestPayloads.Utf8("""{"Title":"Incoming"}"""),
            UpdatedAt = now,
            IsDeleted = false
        };

        var resolved = resolver.Resolve(local, incoming);

        resolved.Should().NotBeNull();
        resolved.SchemaVersion.Should().Be(2);

        var payload = ReadPayload(resolved);
        payload["Title"].GetString().Should().Be("Incoming");
        payload["Priority"].GetString().Should().Be("High");
        resolved.IsDeleted.Should().BeFalse();
    }

    private static SchemaMigrationManager CreateMigrationManager()
    {
        var manager = new SchemaMigrationManager();

        manager.RegisterStep("TaskItem", 1, payload =>
        {
            if (payload["Priority"] is null)
                payload["Priority"] = "High";

            return payload;
        });

        return manager;
    }

    private static Dictionary<string, JsonElement> ReadPayload(SyncEntity entity) =>
        JsonSerializer.Deserialize<Dictionary<string, JsonElement>>(entity.PayloadUtf8)!;
}