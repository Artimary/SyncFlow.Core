using Microsoft.AspNetCore.Mvc;
using NotesApi.Models;
using NotesApi.Services;

namespace NotesApi.Controllers
{
    [ApiController]
    [Route("api/[controller]")]
    public class NotesController : ControllerBase
    {
        private readonly INoteService _noteService;

        public NotesController(INoteService noteService)
        {
            _noteService = noteService;
        }

        // Создать новую заметку
        [HttpPost]
        public async Task<ActionResult<Note>> CreateNote([FromBody] NoteCreateDto dto)
        {
            var note = new Note
            {
                Title = dto.Title,
                Content = dto.Content
            };

            var createdNote = await _noteService.CreateNoteAsync(note);
            return CreatedAtAction(nameof(GetNote), new { id = createdNote.Id }, createdNote);
        }

        // Обновить существующую заметку
        [HttpPut("{id}")]
        public async Task<ActionResult<Note>> UpdateNote(Guid id, [FromBody] NoteUpdateDto dto)
        {
            var note = new Note
            {
                Title = dto.Title,
                Content = dto.Content
            };

            var updatedNote = await _noteService.UpdateNoteAsync(id, note);
            return updatedNote != null ? Ok(updatedNote) : NotFound();
        }

        // Получить список всех заметок
        [HttpGet]
        public async Task<ActionResult<IEnumerable<Note>>> GetAllNotes()
        {
            var notes = await _noteService.GetAllNotesAsync();
            return Ok(notes);
        }

        // Получить конкретную заметку
        [HttpGet("{id}")]
        public async Task<ActionResult<Note>> GetNote(Guid id)
        {
            var note = await _noteService.GetNoteByIdAsync(id);
            return note != null ? Ok(note) : NotFound();
        }

        // Удалить заметку (мягкое удаление)
        [HttpDelete("{id}")]
        public async Task<IActionResult> DeleteNote(Guid id)
        {
            var result = await _noteService.DeleteNoteAsync(id);
            return result ? NoContent() : NotFound();
        }

        // Получить историю версий заметки
        [HttpGet("{id}/history")]
        public async Task<ActionResult<IEnumerable<NoteVersion>>> GetNoteHistory(Guid id)
        {
            var history = await _noteService.GetNoteHistoryAsync(id);
            return Ok(history);
        }
    }

    // DTO классы
    public class NoteCreateDto
    {
        public string Title { get; set; } = string.Empty;
        public string Content { get; set; } = string.Empty;
    }

    public class NoteUpdateDto
    {
        public string Title { get; set; } = string.Empty;
        public string Content { get; set; } = string.Empty;
    }
}