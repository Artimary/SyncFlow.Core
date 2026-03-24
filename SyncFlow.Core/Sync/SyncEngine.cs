using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.Sync
{
    public class SyncEngine<T> where T : SyncEntity
    {
        private readonly IChangeLogStore _log;
        private readonly IEntityAdapter<T> _adapter;
        private readonly IConflictResolver<T> _resolver;
        private readonly ISyncTransport _transport;
        private readonly string _agentId;

        public SyncEngine(
            IChangeLogStore log,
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
            var cursor = await _log.GetCursorAsync(peer.ToString(), ct) 
                         ?? new SyncCursor { LastSyncTime = DateTime.MinValue };

            var since = cursor.LastSyncTime;
            var localBatches = await _log.GetChangesSinceAsync(peer.ToString(), since, ct);

            // Уплощаем батчи в единый outbound batch
            var changes = localBatches
                .Where(b => b.Changes is not null)
                .SelectMany(b => b.Changes)
                .ToList();

            var batch = new ChangeBatch
            {
                Timestamp = DateTime.UtcNow,
                Changes = changes
            };

            var ok = await _transport.PushAsync(peer, batch, ct);

            if (ok && batch.Changes.Count > 0)
            {
                await _log.SetCursorAsync(peer.ToString(), new SyncCursor
                {
                    LastSyncTime = DateTime.UtcNow
                }, ct);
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

            // Идемпотентность на уровне батча
            if (await _log.HasAppliedAsync(batch.Id, ct))
                return 0;

            int applied = 0;

            foreach (var incomingBase in batch.Changes)
            {
                // Если тип не T — пропускаем
                if (incomingBase is not T incomingEntity)
                    continue;

                var local = await _adapter.GetByIdAsync(incomingEntity.Id);
                var winner = _resolver.Resolve(local, incomingEntity);

                if (incomingEntity.IsDeleted || winner.IsDeleted)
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
            }

            await _log.MarkDeliveredAsync(batch.Id, ct);

            await _log.SetCursorAsync(peer.ToString(), new SyncCursor
            {
                LastSyncTime = DateTime.UtcNow
            }, ct);

            return applied;
        }
    }
}