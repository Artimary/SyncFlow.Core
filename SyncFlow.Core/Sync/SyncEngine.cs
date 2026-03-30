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

        // Шаг 3 и 4: Извлечение (Pull) и Применение
        public async Task<int> PullAndApplyAsync(Uri peer, CancellationToken ct = default)
        {
            var cursor = await _log.GetCursorAsync(peer.ToString(), ct);
            var batch = await _transport.PullAsync(peer, cursor?.LastSyncTime, ct);

            if (batch == null || batch.Changes == null || batch.Changes.Count == 0)
                return 0;

            int applied = await ApplyBatchAsync(batch, ct);

            await _log.SetCursorAsync(peer.ToString(), new SyncCursor { LastSyncTime = DateTime.UtcNow }, ct);
            return applied;
        }

        // Шаг 5: Отправка изменений (Push)
        public async Task<int> PushAsync(Uri peer, CancellationToken ct = default)
        {
            // Получаем курсор, чтобы понять, что мы уже отправляли этому пиру
            var cursorKey = $"{peer}_push";
            var cursor = await _log.GetCursorAsync(cursorKey, ct);
            
            // Задаем дефолтное значение DateTime.MinValue, если курс пуст
            var changes = await _log.GetChangesSinceAsync(_agentId, cursor?.LastSyncTime ?? DateTime.MinValue);
            
            var batch = new ChangeBatch
            {
                Id = Guid.NewGuid(),
                Timestamp = DateTime.UtcNow,
                Changes = changes.SelectMany(b => b.Changes).ToList()
            };

            if (batch.Changes.Count == 0) return 0;

            // Отправляем на Агент 1 (POST /api/sync/apply)
            await _transport.PushAsync(peer, batch, ct);

            // Обновляем курсор Push
            await _log.SetCursorAsync(cursorKey, new SyncCursor { LastSyncTime = DateTime.UtcNow }, ct);

            return batch.Changes.Count;
        }

        // Общий метод применения изменений (используется и при Pull, и при приеме Push в ApplyChanges)
        public async Task<int> ApplyBatchAsync(ChangeBatch batch, CancellationToken ct = default)
        {
            if (batch == null || batch.Changes == null || batch.Changes.Count == 0) return 0;
            if (await _log.HasAppliedAsync(batch.Id, ct)) return 0;

            int applied = 0;

            foreach (var incomingBase in batch.Changes)
            {
                var local = await _adapter.GetByIdAsync(incomingBase.Id);
                
                // 1. Десериализуем реальный объект из JSON-строки Payload
                var incomingEntity = System.Text.Json.JsonSerializer.Deserialize<T>(incomingBase.Payload ?? "{}");
                
                if (incomingEntity == null) continue;

                // 2. Восстанавливаем служебные поля через Reflection, так как они init-only
                typeof(SyncEntity).GetProperty(nameof(SyncEntity.Id))?.SetValue(incomingEntity, incomingBase.Id);
                typeof(SyncEntity).GetProperty(nameof(SyncEntity.IsDeleted))?.SetValue(incomingEntity, incomingBase.IsDeleted);

                // 3. Передаем в резолвер полноценный объект типа T
                var winner = _resolver.Resolve(local, incomingEntity);

                if (incomingBase.IsDeleted || (winner != null && winner.IsDeleted))
                {
                    await _adapter.DeleteAsync(winner?.Id ?? incomingBase.Id);
                }
                else if (winner != null && local == null)
                {
                    await _adapter.AddAsync(winner);
                }
                else if (winner != null)
                {
                    await _adapter.UpdateAsync(winner);
                }
                applied++;
            }

            await _log.MarkDeliveredAsync(batch.Id, ct);
            await _log.SaveBatchAsync(batch);

            return applied;
        }
    }
}