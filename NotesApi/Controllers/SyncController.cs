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
        public SyncController(ServerlessSync sync) => _sync = sync;

        [HttpGet("conflicts")]
        public IActionResult GetConflicts()
            => Ok(_sync.GetPendingConflicts());

        public sealed record ResolveConflictRequest(bool UseIncoming);

        [HttpPost("conflicts/{typeName}/{id:guid}/resolve")]
        public async Task<IActionResult> ResolveConflict(string typeName, Guid id, [FromBody] ResolveConflictRequest request)
        {
            var ok = await _sync.ResolveManualAsync(typeName, id, request.UseIncoming);
            return ok ? Ok() : NotFound();
        }

        public SyncController(
            IChangeLogStore changeLogStore,
            SyncEngine<Note> syncEngine,
            IConfiguration configuration,
            IEntityAdapter<Note> adapter)
        {
            _changeLogStore = changeLogStore;
            _syncEngine = syncEngine;
            _configuration = configuration;
            _adapter = adapter;
        }

        /// <summary>
        /// Получить изменения с определенного времени для другого агента
        /// </summary>
        /// <param name="since">Время, с которого получать изменения (ISO 8601)</param>
        /// <param name="limit">Максимальное количество изменений в ответе</param>
        /// <returns>Пакет изменений</returns>
        [HttpGet("changes")]
        [ProducesResponseType(typeof(ChangeBatch), StatusCodes.Status200OK)]
        public async Task<ActionResult<ChangeBatch>> GetChanges(
            [FromQuery] DateTime? since = null,
            [FromQuery] int limit = 100)
        {
            var cursor = new SyncCursor
            {
                LastSyncTime = since ?? DateTime.MinValue
            };

            var changes = await _changeLogStore.GetChangesSinceAsync(cursor, limit);
            return Ok(new ChangeBatch
            {
                Changes = new List<ChangeOperation>(changes),
                Timestamp = DateTime.UtcNow
            });
        }

        /// <summary>
        /// Получить все локальные заметки (для отладки)
        /// </summary>
        [HttpGet("notes")]
        [ProducesResponseType(typeof(List<Note>), StatusCodes.Status200OK)]
        public async Task<ActionResult<List<Note>>> GetAllNotes()
        {
            var notes = await _adapter.GetAllAsync();
            return Ok(notes.ToList());
        }

        /// <summary>
        /// Применить пакет изменений от другого агента (push синхронизация)
        /// </summary>
        /// <param name="batch">Пакет изменений</param>
        [HttpPost("apply")]
        [ProducesResponseType(typeof(SyncApplyResponse), StatusCodes.Status200OK)]
        public async Task<ActionResult<SyncApplyResponse>> ApplyChanges([FromBody] ChangeBatch batch)
        {
            if (batch?.Changes == null || batch.Changes.Count == 0)
                return Ok(new SyncApplyResponse { Applied = 0, Message = "No changes to apply" });

            int applied = 0;

            foreach (var op in batch.Changes)
            {
                try
                {
                    // Проверка идемпотентности
                    if (await _changeLogStore.HasAppliedAsync(op.OperationId, CancellationToken.None))
                        continue;

                    var incomingEntity = JsonSerializer.Deserialize<Note>(op.Payload);
                    if (incomingEntity == null) continue;

                    var local = await _adapter.GetByIdAsync(op.EntityId);

                    // Применяем операцию
                    if (op.Type == OperationType.Delete || incomingEntity.IsDeleted)
                    {
                        if (local != null)
                            await _adapter.DeleteAsync(incomingEntity.Id);
                    }
                    else if (local == null)
                    {
                        // Новая заметка
                        await _adapter.AddAsync(incomingEntity);
                    }
                    else if (incomingEntity.LastModified > local.LastModified)
                    {
                        // Обновление (LWW)
                        await _adapter.UpdateAsync(incomingEntity);
                    }
                    // Иначе локальная версия новее, игнорируем

                    applied++;
                    await _changeLogStore.MarkDeliveredAsync(op.OperationId, op.AgentId, CancellationToken.None);
                }
                catch (Exception ex)
                {
                    // Логируем ошибку, но продолжаем обработку других операций
                    Console.WriteLine($"Error applying operation {op.OperationId}: {ex.Message}");
                }
            }

            return Ok(new SyncApplyResponse
            {
                Applied = applied,
                Total = batch.Changes.Count,
                Message = $"Applied {applied}/{batch.Changes.Count} changes"
            });
        }

        /// <summary>
        /// Запустить полную синхронизацию со всеми пирами (двусторонняя)
        /// </summary>
        [HttpPost("sync-all")]
        [ProducesResponseType(typeof(SyncAllResponse), StatusCodes.Status200OK)]
        public async Task<ActionResult<SyncAllResponse>> SyncWithAllPeers()
        {
            var peers = _configuration.GetSection("SyncFlow:Peers").Get<List<string>>() ?? new();
            var results = new List<PeerSyncResult>();

            foreach (var peerUrl in peers)
            {
                var result = await SyncWithPeer(peerUrl);
                results.Add(result);
            }

            return Ok(new SyncAllResponse
            {
                Message = "Synchronization with all peers completed",
                Results = results,
                Timestamp = DateTime.UtcNow
            });
        }

        [HttpPost("sync-peer")]
        [ProducesResponseType(typeof(PeerSyncResult), StatusCodes.Status200OK)]
        public async Task<ActionResult<PeerSyncResult>> SyncWithSpecificPeer([FromQuery] string peerUrl)
        {
            if (string.IsNullOrWhiteSpace(peerUrl))
                return BadRequest("Peer URL is required");

            var result = await SyncWithPeer(peerUrl);
            return Ok(result);
        }

        [HttpGet("status")]
        [ProducesResponseType(typeof(SyncStatusResponse), StatusCodes.Status200OK)]
        public async Task<ActionResult<SyncStatusResponse>> GetSyncStatus()
        {
            var allNotes = await _adapter.GetAllAsync();
            var recentChanges = await _changeLogStore.GetChangesSinceAsync(
                new SyncCursor { LastSyncTime = DateTime.UtcNow.AddHours(-1) },
                int.MaxValue
            );

            return Ok(new SyncStatusResponse
            {
                TotalNotes = allNotes.Count(),
                RecentChangesCount = recentChanges.ToList().Count,
                LastSync = DateTime.UtcNow,
                AgentId = _configuration["SyncFlow:AgentId"] ?? "unknown"
            });
        }

        private async Task<PeerSyncResult> SyncWithPeer(string peerUrl)
        {
            try
            {
                var uri = new Uri(peerUrl);

                var pulled = await _syncEngine.PullAndApplyAsync(uri);

                var pushed = await _syncEngine.PushAsync(uri);

                return new PeerSyncResult
                {
                    Peer = peerUrl,
                    Success = true,
                    PulledChanges = pulled,
                    PushedChanges = 0,
                    Message = $"Pulled {pulled} changes, pushed changes to peer"
                };
            }
            catch (Exception ex)
            {
                return new PeerSyncResult
                {
                    Peer = peerUrl,
                    Success = false,
                    Error = ex.Message,
                    Message = $"Sync failed: {ex.Message}"
                };
            }
        }
    }

    public class ChangeBatch
    {
        public List<ChangeOperation> Changes { get; set; } = new();

        public DateTime Timestamp { get; set; } = DateTime.UtcNow;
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