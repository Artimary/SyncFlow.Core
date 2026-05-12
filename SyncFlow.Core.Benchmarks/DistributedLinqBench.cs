using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Running;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Classes;

namespace SyncFlow.Core.Benchmarks;

[MemoryDiagnoser]
public class DistributedLinqBench
{
    private List<List<SyncEntity>> _nodes = [];
    private DynamicLinqService _linq = default!;

    [Params(4, 8)]
    public int NodeCount { get; set; }

    [Params(50_000)]
    public int RowsPerNode { get; set; }

    [GlobalSetup]
    public void Setup()
    {
        var rnd = new Random(42);
        _nodes = Enumerable.Range(0, NodeCount)
            .Select(_ => Enumerable.Range(0, RowsPerNode).Select(i => new SyncEntity
            {
                Id = Guid.NewGuid(),
                TypeName = "Note",
                SchemaVersion = 1,
                Payload = $$"""{"Project":"P{{rnd.Next(1,200)}}","Priority":{{rnd.Next(1,5)}}}""",
                UpdatedAt = DateTime.UtcNow
            }).ToList()).ToList();

        _linq = new DynamicLinqService(typeName => _nodes.SelectMany(x => x).Where(e => e.TypeName == typeName));
    }

    [Benchmark]
    public int FilterByProject_Count()
        => _linq.Query("Note").Where(x => x.Get<string>("Project") == "P42").Count();

    [Benchmark]
    public int RangeFilter_Count()
        => _linq.Query("Note").Where(x => x.Get<int>("Priority") >= 3).Count();
}

public static class Program
{
    public static void Main(string[] args)
        => BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
}