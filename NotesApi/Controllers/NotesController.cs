using Microsoft.AspNetCore.Mvc;
using NotesApi.Models;
using NotesApi.Services;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;
using System.Text.Json;

namespace NotesApi.Controllers
{
    [ApiController]
    [Route("api/[controller]")]
    public class NotesController : ControllerBase
    {
        private readonly INoteService _noteService;
        private readonly IChangeLogStore _changeLogStore;
        private readonly string _agentId;

        public NotesController(INoteService noteService, IChangeLogStore changeLogStore, IConfiguration configuration)
        {
            _noteService = noteService;
            _changeLogStore = changeLogStore;
            _agentId = configuration["AGENT_ID"] ?? "unknown-agent";
        }

        [HttpPost]
        public async Task<IActionResult> CreateNote([FromBody] CreateNoteRequest request)
        {
            // 1. Сохранение в локальную базу данных через сервис
            var note = await _noteService.CreateNoteAsync(request.Title, request.Content);

            // 2. Запись в локальный журнал изменений агента (changes.ndjson)
            var batch = new ChangeBatch
            {
                Id = Guid.NewGuid(),
                Timestamp = DateTime.UtcNow,
                Changes = new List<SyncEntity>
                {
                    new SyncEntity
                    {
                        Id = note.Id,
                        TypeName = "Note",
                        Payload = JsonSerializer.Serialize(note),
                        IsDeleted = false
                    }
                }
            };
            await _changeLogStore.SaveBatchAsync(batch);

            return CreatedAtAction(nameof(GetNote), new { id = note.Id }, note);
        }

        [HttpPut("{id}")]
        public async Task<ActionResult<Note>> UpdateNote(Guid id, [FromBody] UpdateNoteRequest request)
        {
            var note = await _noteService.UpdateNoteAsync(id, request.Title, request.Content);
            if (note == null)
                return NotFound();

            var batch = new ChangeBatch
            {
                Id = Guid.NewGuid(),
                Timestamp = DateTime.UtcNow,
                Changes = new List<SyncEntity>
                {
                    new SyncEntity
                    {
                        Id = note.Id,
                        TypeName = "Note",
                        Payload = JsonSerializer.Serialize(note),
                        IsDeleted = false
                    }
                }
            };
            
            await _changeLogStore.SaveBatchAsync(batch);

            return Ok(note);
        }

        [HttpGet]
        public async Task<ActionResult<IEnumerable<Note>>> GetAllNotes()
        {
            var notes = await _noteService.GetAllNotesAsync();
            return Ok(notes);
        }

        [HttpGet("{id}")]
        public async Task<ActionResult<Note>> GetNote(Guid id)
        {
            var note = await _noteService.GetNoteAsync(id);
            if (note == null)
                return NotFound();

            return Ok(note);
        }

        [HttpDelete("{id}")]
        public async Task<ActionResult> DeleteNote(Guid id)
        {
            var result = await _noteService.DeleteNoteAsync(id);
            if (!result)
                return NotFound();

            var batch = new ChangeBatch
            {
                Id = Guid.NewGuid(),
                Timestamp = DateTime.UtcNow,
                Changes = new List<SyncEntity>
                {
                    new SyncEntity
                    {
                        Id = id,
                        TypeName = "Note",
                        Payload = "{}",
                        IsDeleted = true
                    }
                }
            };
            
            await _changeLogStore.SaveBatchAsync(batch);

            return NoContent();
        }
    }

    public class CreateNoteRequest
    {
        public string Title { get; set; } = string.Empty;
        public string Content { get; set; } = string.Empty;
    }

    public class UpdateNoteRequest
    {
        public string Title { get; set; } = string.Empty;
        public string Content { get; set; } = string.Empty;
    }
}