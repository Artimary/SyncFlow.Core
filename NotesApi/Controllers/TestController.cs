using Microsoft.AspNetCore.Mvc;
using NotesApi.Models;
using NotesApi.Services;

namespace NotesApi.Controllers
{
    [ApiController]
    [Route("api/test")]
    public class TestController : ControllerBase
    {
        private readonly INoteService _noteService;

        public TestController(INoteService noteService)
        {
            _noteService = noteService;
        }

        [HttpPost("create")]
        public async Task<ActionResult<Note>> CreateTestNote()
        {
            var note = new Note
            {
                Title = "Test Note",
                Content = "This is a test note content"
            };

            return await _noteService.CreateNoteAsync(note);
        }

        [HttpPut("update/{id}")]
        public async Task<ActionResult<Note>> UpdateTestNote(Guid id)
        {
            var updatedNote = new Note
            {
                Title = "Updated Title",
                Content = "Updated content"
            };

            return await _noteService.UpdateNoteAsync(id, updatedNote);
        }
    }
}