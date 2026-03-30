using Microsoft.AspNetCore.Mvc;
using NotesApi.Models;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;
using SyncFlow.Core.Sync;
using System.Text.Json;

namespace NotesApi.Controllers
{
    [ApiController]
    [Route("api/[controller]")]
    [Produces("application/json")]
    public class SyncController : ControllerBase
    {
        private readonly IChangeLogStore _changeLogStore;
        private readonly SyncEngine<Note> _syncEngine;
        private readonly IConfiguration _configuration;
        private readonly IEntityAdapter<Note> _adapter;
        private readonly ServerlessSync _sync;
        private readonly string _agentId;

        public SyncController(
            IChangeLogStore changeLogStore,
            SyncEngine<Note> syncEngine,
            IConfiguration configuration,
            IEntityAdapter<Note> adapter,
            ServerlessSync sync)
        {
            _changeLogStore = changeLogStore;
            _syncEngine = syncEngine;
            _configuration = configuration;
            _adapter = adapter;
            _sync = sync;
            _agentId = _configuration["SyncFlow:AgentId"] ?? "unknown";
        }

        [HttpGet("conflicts")]
        public IActionResult GetConflicts() => Ok(_sync.GetPendingConflicts());

        public sealed record ResolveConflictRequest(bool UseIncoming);

        [HttpPost("conflicts/{typeName}/{id:guid}/resolve")]
        public async Task<IActionResult> ResolveConflict(string typeName, Guid id, [FromBody] ResolveConflictRequest request)
        {
            var ok = await _sync.ResolveManualAsync(typeName, id, request.UseIncoming);
            return ok ? Ok() : NotFound();
        }

        [HttpGet("changes")]
        public async Task<ActionResult<ChangeBatch>> GetChanges(
            [FromQuery] DateTime? since = null,
            [FromQuery] int limit = 100)
        {
            DateTime timeFilter = since ?? DateTime.MinValue;
            var changes = await _changeLogStore.GetChangesSinceAsync(_agentId, timeFilter);
            
            var responseBatch = new ChangeBatch
            {
                Changes = changes.SelectMany(b => b.Changes).ToList()
            };

            return Ok(responseBatch);
        }

        [HttpGet("notes")]
        public async Task<ActionResult<List<Note>>> GetAllNotes()
        {
            var notes = await _adapter.GetAllAsync();
            return Ok(notes.ToList());
        }

        [HttpPost("apply")]
        public async Task<ActionResult<SyncApplyResponse>> ApplyChanges([FromBody] ChangeBatch batch)
        {
            if (batch == null || batch.Changes == null || !batch.Changes.Any())
                return Ok(new SyncApplyResponse { Applied = 0, Total = 0 });

            // Обязательно вызовите метод ApplyBatchAsync вашего движка!
            int appliedCount = await _syncEngine.ApplyBatchAsync(batch);

            return Ok(new SyncApplyResponse { Applied = appliedCount, Total = batch.Changes.Count });
        }

        [HttpPost("sync-all")]
        public async Task<ActionResult<SyncAllResponse>> SyncWithAllPeers()
        {
            var peers = _configuration.GetSection("SyncFlow:Peers").Get<List<string>>() ?? new();
            var results = new List<PeerSyncResult>();

            foreach (var peerUrl in peers)
                results.Add(await SyncWithPeer(peerUrl));

            return Ok(new SyncAllResponse { Message = "Done", Results = results });
        }

        [HttpPost("sync-peer")]
        public async Task<ActionResult<PeerSyncResult>> SyncWithSpecificPeer([FromQuery] string peerUrl)
            => Ok(await SyncWithPeer(peerUrl));

        private async Task<PeerSyncResult> SyncWithPeer(string peerUrl)
        {
            try
            {
                var uri = new Uri(peerUrl);
                var pulled = await _syncEngine.PullAndApplyAsync(uri);
                var pushed = await _syncEngine.PushAsync(uri);

                return new PeerSyncResult { Peer = peerUrl, Success = true, PulledChanges = pulled };
            }
            catch (Exception ex)
            {
                return new PeerSyncResult { Peer = peerUrl, Success = false, Error = ex.Message };
            }
        }
    }

    public class SyncApplyResponse
    {
        public int Applied { get; set; }
        public int Total { get; set; }
        public string Message { get; set; } = string.Empty;
    }

    public class SyncAllResponse
    {
        public string Message { get; set; } = string.Empty;
        public List<PeerSyncResult> Results { get; set; } = new();
        public DateTime Timestamp { get; set; } = DateTime.UtcNow;
    }

    public class PeerSyncResult
    {
        public string Peer { get; set; } = string.Empty;
        public bool Success { get; set; }
        public int PulledChanges { get; set; }
        public int PushedChanges { get; set; }
        public string? Error { get; set; }
        public string Message { get; set; } = string.Empty;
    }

    public class SyncStatusResponse
    {
        public string AgentId { get; set; } = string.Empty;
        public int TotalNotes { get; set; }
        public int RecentChangesCount { get; set; }
        public DateTime LastSync { get; set; }
    }
}