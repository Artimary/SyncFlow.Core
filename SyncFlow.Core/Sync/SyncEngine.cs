using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;
using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace SyncFlow.Core.Sync
{
    public class SyncEngine<T> where T : SyncEntity
    {
        private readonly IChangeLogStore _log;
        private readonly IEntityAdapter<T> _adapter;
        private readonly IConflictResolver<T> _resolver;
        private readonly ISyncTransport _transport;
        private readonly string _agentId;

        public SyncEngine(IChangeLogStore log,
                          IEntityAdapter<T> adapter,
                          IConflictResolver<T> resolver,
                          ISyncTransport transport,
                          string agentId)
        {
            _log = log;
            _adapter = adapter;
            _resolver = resolver;
            _transport = transport;
            _agentId = agentId;
        }

        // Сбор и отправка локальных изменений
        public async Task<bool> PushAsync(Uri peer, CancellationToken ct = default)
        {
            var cursor = await _log.GetCursorAsync(peer.ToString(), ct) ?? new SyncCursor { LastSyncTime = DateTime.MinValue };
            var changes = await _log.GetChangesSinceAsync(cursor, 500, ct);
            var batch = new ChangeBatch { Changes = new List<ChangeOperation>(changes) };
            var ok = await _transport.PushAsync(peer, batch, ct);
            if (ok && batch.Changes.Count > 0)
            {
                var newCursor = new SyncCursor { LastSyncTime = DateTime.UtcNow };
                await _log.SetCursorAsync(peer.ToString(), newCursor, ct);
            }
            return ok;
        }

        // Получение и применение удаленных изменений
        public async Task<int> PullAndApplyAsync(Uri peer, CancellationToken ct = default)
        {
            var cursor = await _log.GetCursorAsync(peer.ToString(), ct);
            var batch = await _transport.PullAsync(peer, cursor?.LastSyncTime, ct);
            if (batch == null || batch.Changes == null || batch.Changes.Count == 0)
                return 0;

            int applied = 0;
            foreach (var op in batch.Changes)
            {
                if (await _log.HasAppliedAsync(op.OperationId, ct))
                    continue;

                var incomingEntity = JsonSerializer.Deserialize<T>(op.Payload);
                if (incomingEntity == null) continue;

                var local = await _adapter.GetByIdAsync(op.EntityId);
                var winner = _resolver.Resolve(local, incomingEntity);

                if (op.Type == OperationType.Delete || winner.IsDeleted)
                {
                    await _adapter.DeleteAsync(winner.Id);
                }
                else if (local == null)
                {
                    await _adapter.AddAsync(winner);
                }
                else
                {
                    await _adapter.UpdateAsync(winner);
                }

                applied++;
                await _log.MarkDeliveredAsync(op.OperationId, _agentId, ct);
            }

            await _log.SetCursorAsync(peer.ToString(), new SyncCursor
            {
                LastSyncTime = DateTime.UtcNow
            }, ct);

            return applied;
        }
    }
}