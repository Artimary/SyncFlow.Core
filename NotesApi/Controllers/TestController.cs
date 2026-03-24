using Microsoft.AspNetCore.Mvc;
using NotesApi.Services;

namespace NotesApi.Controllers
{
    [ApiController]
    [Route("api/[controller]")]
    public class TestController : ControllerBase
    {
        private readonly INoteService _noteService;

        public TestController(INoteService noteService)
        {
            _noteService = noteService;
        }

        [HttpGet("create-test-note")]
        public async Task<IActionResult> CreateTestNote()
        {
            var note = await _noteService.CreateNoteAsync(
                "Test Note",
                "This is a test content"
            );
            return Ok(new { message = "Test note created", noteId = note.Id });
        }

        [HttpGet("update-test-note/{id}")]
        public async Task<IActionResult> UpdateTestNote(Guid id)
        {
            var note = await _noteService.UpdateNoteAsync(
                id,
                "Updated Title",
                "Updated content"
            );

            if (note == null)
                return NotFound();

            return Ok(new { message = "Note updated", note });
        }

        [HttpGet("delete-test-note/{id}")]
        public async Task<IActionResult> DeleteTestNote(Guid id)
        {
            var result = await _noteService.DeleteNoteAsync(id);

            if (!result)
                return NotFound();

            return Ok(new { message = "Note deleted" });
        }
    }
}