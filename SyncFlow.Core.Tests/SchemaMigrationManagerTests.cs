using System.Reflection;
using System.Text.Json;
using System.Text.Json.Nodes;
using FluentAssertions;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Classes;
using Xunit;

namespace SyncFlow.Core.Tests;

public sealed class SchemaMigrationManagerTests
{
    [Fact]
    public void Upgrade_Should_Upgrade_V1_To_V2_And_Add_Default_Priority()
    {
        var manager = new SchemaMigrationManager();

        manager.RegisterStep("TaskItem", 1, payload =>
        {
            payload["Priority"] = "High";
            return payload;
        });

        var payload = JsonNode.Parse("""{"Title":"Title from v1"}""")!.AsObject();

        var upgraded = manager.Upgrade("TaskItem", 1, 2, payload);

        upgraded["Title"]!.GetValue<string>().Should().Be("Title from v1");
        upgraded["Priority"]!.GetValue<string>().Should().Be("High");
    }

    [Fact]
    public void Upgrade_Should_Preserve_Offline_Title_And_Add_Default_Priority()
    {
        var manager = new SchemaMigrationManager();

        manager.RegisterStep("TaskItem", 1, payload =>
        {
            if (payload["Priority"] is null)
                payload["Priority"] = "High";

            return payload;
        });

        var payload = JsonNode.Parse("""{"Title":"New Title"}""")!.AsObject();

        var upgraded = manager.Upgrade("TaskItem", 1, 2, payload);

        upgraded["Title"]!.GetValue<string>().Should().Be("New Title");
        upgraded["Priority"]!.GetValue<string>().Should().Be("High");
    }

    [Fact]
    public void Upgrade_Should_Throw_When_Migration_Step_Is_Missing()
    {
        var manager = new SchemaMigrationManager();
        var payload = JsonNode.Parse("""{"Title":"Title from v1"}""")!.AsObject();

        Action act = () => manager.Upgrade("TaskItem", 1, 2, payload);

        act.Should().Throw<InvalidOperationException>()
            .WithMessage("*Missing migration step*");
    }

    [Fact]
    public void Upgrade_Should_Throw_On_Downgrade()
    {
        var manager = new SchemaMigrationManager();
        var payload = JsonNode.Parse("""{"Title":"Title from v2","Priority":"High"}""")!.AsObject();

        Action act = () => manager.Upgrade("TaskItem", 2, 1, payload);

        act.Should().Throw<InvalidOperationException>()
            .WithMessage("*Downgrade is not supported*");
    }
}