using Microsoft.AspNetCore.Mvc;
using SyncFlow.Core.Sync;

namespace NotesApi.Controllers;

[ApiController]
[Route("api/debug/sync")]
public sealed class SyncDebugController : ControllerBase
{
    private readonly SyncEngine _engine;

    public SyncDebugController(SyncEngine engine) => _engine = engine;

    [HttpPost("pull")]
    public async Task<IActionResult> Pull([FromQuery] string peer, CancellationToken ct)
    {
        if (!Uri.TryCreate(peer, UriKind.Absolute, out var uri))
            return BadRequest("Invalid peer URL.");

        var applied = await _engine.PullAndApplyAsync(uri, ct);
        return Ok(new { applied });
    }

    [HttpPost("push")]
    public async Task<IActionResult> Push([FromQuery] string peer, CancellationToken ct)
    {
        if (!Uri.TryCreate(peer, UriKind.Absolute, out var uri))
            return BadRequest("Invalid peer URL.");

        var pushed = await _engine.PushAsync(uri, ct);
        return Ok(new { pushed });
    }
}