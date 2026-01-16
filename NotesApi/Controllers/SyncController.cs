using Microsoft.AspNetCore.Mvc;
using NotesApi.Models;
using NotesApi.Services;

namespace NotesApi.Controllers
{
    [ApiController]
    [Route("api/[controller]")]
    public class SyncController : ControllerBase
    {
        private readonly INoteService _noteService;

        public SyncController(INoteService noteService)
        {
            _noteService = noteService;
        }

        // Синхронизация изменений
        [HttpPost]
        public async Task<ActionResult<SyncResponse>> Sync([FromBody] SyncRequest request)
        {
            var changes = await _noteService.GetChangesSinceAsync(request.LastSync);
            return Ok(new SyncResponse
            {
                Changes = changes,
                CurrentServerTime = DateTime.UtcNow
            });
        }
    }

    public class SyncRequest
    {
        public DateTime LastSync { get; set; }
    }

    public class SyncResponse
    {
        public IEnumerable<Note> Changes { get; set; }
        public DateTime CurrentServerTime { get; set; }
    }
}