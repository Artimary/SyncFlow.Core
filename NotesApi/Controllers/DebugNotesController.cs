using System.Text.Json;
using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using NotesApi.Data;
using NotesApi.Models;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Interfaces;

namespace NotesApi.Controllers;

[ApiController]
[Route("api/debug/notes")]
public sealed class DebugNotesController : ControllerBase
{
    private readonly AppDbContext _db;
    private readonly IServiceProvider _serviceProvider;
    private readonly bool _syncEnabled;

    public DebugNotesController(
        AppDbContext db,
        IServiceProvider serviceProvider,
        IConfiguration configuration)
    {
        _db = db;
        _serviceProvider = serviceProvider;
        _syncEnabled = configuration.GetValue<bool>("SyncFlow:Enabled");
    }

    [HttpGet("count")]
    public async Task<ActionResult<object>> Count(CancellationToken ct)
        => Ok(new { count = await _db.Notes.CountAsync(ct) });

    [HttpGet("{id:guid}")]
    public async Task<ActionResult<Note>> GetById(Guid id, CancellationToken ct)
    {
        var note = await _db.Notes.FindAsync(new object?[] { id }, ct);
        return note is null ? NotFound() : Ok(note);
    }

    [HttpPost]
    public async Task<ActionResult<Note>> Create([FromBody] DebugNoteWriteRequest request, CancellationToken ct)
    {
        var note = await UpsertCoreAsync(Guid.NewGuid(), request, ct);
        return CreatedAtAction(nameof(GetById), new { id = note.Id }, note);
    }

    [HttpPut("{id:guid}")]
    public async Task<ActionResult<Note>> Upsert(Guid id, [FromBody] DebugNoteWriteRequest request, CancellationToken ct)
    {
        var note = await UpsertCoreAsync(id, request, ct);
        return Ok(note);
    }

    [HttpDelete("{id:guid}")]
    public async Task<IActionResult> Delete(Guid id, CancellationToken ct)
    {
        var note = await _db.Notes.FindAsync(new object?[] { id }, ct);
        if (note is null)
            return NotFound();

        var snapshot = new Note
        {
            Id = note.Id,
            Title = note.Title,
            Content = note.Content,
            CreatedAt = note.CreatedAt,
            UpdatedAt = DateTime.UtcNow
        };

        _db.Notes.Remove(note);
        _db.NoteVersions.Add(new NoteVersion
        {
            Id = Guid.NewGuid(),
            NoteId = snapshot.Id,
            Data = JsonSerializer.Serialize(snapshot),
            CreatedAt = snapshot.UpdatedAt
        });

        await AppendChangeLogAsync(snapshot, isDeleted: true, ct);
        await _db.SaveChangesAsync(ct);

        return NoContent();
    }

    private async Task<Note> UpsertCoreAsync(Guid id, DebugNoteWriteRequest request, CancellationToken ct)
    {
        var now = DateTime.UtcNow;
        var note = await _db.Notes.FindAsync(new object?[] { id }, ct);

        if (note is null)
        {
            note = new Note
            {
                Id = id,
                CreatedAt = NormalizeUtc(request.CreatedAtUtc ?? request.UpdatedAtUtc ?? now)
            };

            _db.Notes.Add(note);
        }
        else if (request.CreatedAtUtc.HasValue)
        {
            note.CreatedAt = NormalizeUtc(request.CreatedAtUtc.Value);
        }

        note.Title = request.Title;
        note.Content = request.Content;
        note.UpdatedAt = NormalizeUtc(request.UpdatedAtUtc ?? now);

        _db.NoteVersions.Add(new NoteVersion
        {
            Id = Guid.NewGuid(),
            NoteId = note.Id,
            Data = JsonSerializer.Serialize(note),
            CreatedAt = note.UpdatedAt
        });

        await AppendChangeLogAsync(note, isDeleted: false, ct);
        await _db.SaveChangesAsync(ct);

        return note;
    }

    private async Task AppendChangeLogAsync(Note note, bool isDeleted, CancellationToken ct)
    {
        if (!_syncEnabled)
            return;

        var changeLogStore = _serviceProvider.GetService<IChangeLogStore>();
        var mapper = _serviceProvider.GetService<IDynamicEntityMapper>();

        if (changeLogStore is null || mapper is null)
            throw new InvalidOperationException("SyncFlow is enabled, but change log services are not available.");

        var typeName = typeof(Note).AssemblyQualifiedName
            ?? typeof(Note).FullName
            ?? typeof(Note).Name;

        var payloadJson = JsonSerializer.Serialize(note);

        var syncEntity = new SyncEntity
        {
            Id = note.Id,
            TypeName = typeName,
            SchemaVersion = 1,
            Payload = payloadJson,
            UpdatedAt = note.UpdatedAt,
            IsDeleted = isDeleted
        };

        _db.NoteVersions.Add(new NoteVersion
        {
            Id = Guid.NewGuid(),
            NoteId = note.Id,
            Data = payloadJson,
            CreatedAt = note.UpdatedAt
        });

        var batch = new ChangeBatch
        {
            Id = Guid.NewGuid(),
            Timestamp = syncEntity.UpdatedAt,
            Changes = new List<SyncEntity> { syncEntity }
        };

        await changeLogStore.SaveBatchAsync(batch, ct);
    }

    private static DateTime NormalizeUtc(DateTime value)
        => value.Kind switch
        {
            DateTimeKind.Utc => value,
            DateTimeKind.Local => value.ToUniversalTime(),
            _ => DateTime.SpecifyKind(value, DateTimeKind.Utc)
        };
}

public sealed class DebugNoteWriteRequest
{
    public string Title { get; set; } = string.Empty;
    public string Content { get; set; } = string.Empty;
    public DateTime? CreatedAtUtc { get; set; }
    public DateTime? UpdatedAtUtc { get; set; }
}