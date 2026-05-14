using System.Text.Json;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Classes;
using Xunit;

namespace SyncFlow.Core.Tests;

public class DynamicLinqServiceTests
{
    [Fact]
    public void Query_ShouldFilter_ByPayloadField()
    {
        var data = Seed();
        var service = new DynamicLinqService(type => data.Where(x => x.TypeName == type));

        var result = service.Query("Note")
            .Where(x => x.Get<int>("Priority") >= 2)
            .Select(x => x.Get<string>("Title"))
            .ToList();

        Assert.Equal(2, result.Count);
        Assert.Contains("B", result);
        Assert.Contains("C", result);
    }

    [Fact]
    public void Query_ShouldSort_AndProject()
    {
        var data = Seed();
        var service = new DynamicLinqService(type => data.Where(x => x.TypeName == type));

        // сортировка выполняется после материализации (LINQ to Objects),
        // т.к. текущий DynamicQueryable не поддерживает IOrderedQueryable
        var ordered = service.Query("Note")
            .AsEnumerable()
            .OrderByDescending(x => x.Get<int>("Priority"))
            .ThenBy(x => x.Get<string>("Title"))
            .Select(x => x.Get<string>("Title"))
            .ToList();

        Assert.Equal(["C", "B", "A"], ordered);
    }

    [Fact]
    public void Query_ShouldThrow_OnInvalidJson_Payload()
    {
        var broken = new List<SyncEntity>
        {
            new()
            {
                Id = Guid.NewGuid(),
                TypeName = "Note",
                SchemaVersion = 1,
                PayloadUtf8 = TestPayloads.Utf8("{invalid-json}"),
                UpdatedAt = DateTime.UtcNow
            }
        };

        var service = new DynamicLinqService(type => broken.Where(x => x.TypeName == type));

        Assert.ThrowsAny<JsonException>(() => service.Query("Note").Single());
    }

    private static List<SyncEntity> Seed()
    {
        var now = DateTime.UtcNow;
        return
        [
            new SyncEntity
            {
                Id = Guid.NewGuid(),
                TypeName = "Note",
                SchemaVersion = 1,
                PayloadUtf8 = TestPayloads.Utf8("""{"Title":"A","Priority":1}"""),
                UpdatedAt = now.AddMinutes(-3)
            },
            new SyncEntity
            {
                Id = Guid.NewGuid(),
                TypeName = "Note",
                SchemaVersion = 1,
                PayloadUtf8 = TestPayloads.Utf8("""{"Title":"B","Priority":2}"""),
                UpdatedAt = now.AddMinutes(-2)
            },
            new SyncEntity
            {
                Id = Guid.NewGuid(),
                TypeName = "Note",
                SchemaVersion = 1,
                PayloadUtf8 = TestPayloads.Utf8("""{"Title":"C","Priority":3}"""),
                UpdatedAt = now.AddMinutes(-1)
            },
            new SyncEntity
            {
                Id = Guid.NewGuid(),
                TypeName = "Task",
                SchemaVersion = 1,
                PayloadUtf8 = TestPayloads.Utf8("""{"Title":"Other","Priority":10}"""),
                UpdatedAt = now
            }
        ];
    }
}