using System.Diagnostics;
using Microsoft.AspNetCore.Mvc;
using NotesApi.Models;
using NotesApi.Services;

namespace NotesApi.Controllers;

[ApiController]
[Route("api/debug/residents")]
public sealed class DebugResidentsController : ControllerBase
{
    private readonly IResidentService _service;

    public DebugResidentsController(IResidentService service)
    {
        _service = service;
    }

    [HttpGet("count")]
    public async Task<ActionResult<object>> Count(CancellationToken ct)
        => Ok(new { count = await _service.CountAsync(ct) });

    [HttpGet("{id:guid}")]
    public async Task<ActionResult<Resident>> GetById(Guid id, CancellationToken ct)
    {
        var resident = await _service.GetResidentAsync(id, ct);
        return resident is null ? NotFound() : Ok(resident);
    }

    [HttpPost]
    public async Task<ActionResult<Resident>> Create([FromBody] ResidentWriteRequest request, CancellationToken ct)
    {
        var resident = await _service.CreateResidentAsync(request.FullName, request.Address, ct);
        return CreatedAtAction(nameof(GetById), new { id = resident.Id }, resident);
    }

    [HttpPut("{id:guid}")]
    public async Task<ActionResult<Resident>> Upsert(Guid id, [FromBody] ResidentWriteRequest request, CancellationToken ct)
    {
        var resident = new Resident
        {
            Id = id,
            FullName = request.FullName,
            Address = request.Address
        };

        var saved = await _service.UpsertResidentAsync(resident, ct);
        return Ok(saved);
    }

    [HttpPost("bulk")]
    public async Task<ActionResult<BulkResidentResponse>> BulkInsert([FromBody] BulkResidentRequest request, CancellationToken ct)
    {
        var total = Math.Max(1, request.Count);
        var batchSize = Math.Max(1, request.BatchSize);

        var totalInserted = 0L;
        var batchCount = 0;
        Guid firstId = Guid.Empty;
        Guid lastId = Guid.Empty;

        var sw = Stopwatch.StartNew();

        for (var offset = 0; offset < total; offset += batchSize)
        {
            var currentSize = Math.Min(batchSize, total - offset);
            var batch = new List<Resident>(currentSize);

            for (var i = 0; i < currentSize; i++)
            {
                var index = offset + i + 1;
                var resident = new Resident
                {
                    Id = Guid.NewGuid(),
                    FullName = $"{request.FullNamePrefix} {index}",
                    Address = $"{request.AddressPrefix} {index}"
                };

                if (firstId == Guid.Empty)
                    firstId = resident.Id;

                lastId = resident.Id;
                batch.Add(resident);
            }

            totalInserted += await _service.BulkInsertAsync(batch, ct);
            batchCount++;
        }

        sw.Stop();

        return Ok(new BulkResidentResponse
        {
            Requested = total,
            Inserted = totalInserted,
            Batches = batchCount,
            FirstId = firstId,
            LastId = lastId,
            ElapsedMs = sw.ElapsedMilliseconds
        });
    }

    [HttpDelete("{id:guid}")]
    public async Task<IActionResult> Delete(Guid id, CancellationToken ct)
    {
        var deleted = await _service.DeleteResidentAsync(id, ct);
        return deleted ? NoContent() : NotFound();
    }
}

public sealed class ResidentWriteRequest
{
    public string FullName { get; set; } = string.Empty;
    public string Address { get; set; } = string.Empty;
}

public sealed class BulkResidentRequest
{
    public int Count { get; set; } = 1;
    public int BatchSize { get; set; } = 1000;
    public string FullNamePrefix { get; set; } = "Resident";
    public string AddressPrefix { get; set; } = "Address";
}

public sealed class BulkResidentResponse
{
    public long Requested { get; set; }
    public long Inserted { get; set; }
    public int Batches { get; set; }
    public Guid FirstId { get; set; }
    public Guid LastId { get; set; }
    public long ElapsedMs { get; set; }
}