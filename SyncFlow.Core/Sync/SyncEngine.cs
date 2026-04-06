using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Interfaces;
using System.Reflection;

namespace SyncFlow.Core.Sync
{
    public class SyncEngine<T> where T : SyncEntity
    {
        private readonly IChangeLogStore _log;
        private readonly IEntityAdapter<T> _adapter;
        private readonly IConflictResolver<T> _resolver;
        private readonly ISyncTransport _transport;
        private readonly string _agentId;
        private readonly ISchemaManager? _schemaManager;
        private readonly IDynamicEntityMapper? _dynamicMapper;

        public SyncEngine(
            IChangeLogStore log,
            IEntityAdapter<T> adapter,
            IConflictResolver<T> resolver,
            ISyncTransport transport,
            string agentId,
            ISchemaManager? schemaManager = null,
            IDynamicEntityMapper? dynamicMapper = null)
        {
            _log = log;
            _adapter = adapter;
            _resolver = resolver;
            _transport = transport;
            _agentId = agentId;
            _schemaManager = schemaManager;
            _dynamicMapper = dynamicMapper;
        }

        // Шаг 3 и 4: Извлечение (Pull) и Применение
        public async Task<int> PullAndApplyAsync(Uri peer, CancellationToken ct = default)
        {
            var cursor = await _log.GetCursorAsync(peer.ToString(), ct);
            var batch = await _transport.PullAsync(peer, cursor?.LastSyncTime, ct);

            if (batch == null || batch.Changes == null || batch.Changes.Count == 0)
                return 0;

            // ensure schema exists before apply
            if (_schemaManager != null)
            {
                foreach (var e in batch.Changes.OfType<SyncEntity>())
                {
                    var localSchema = await TryGetSchemaAsync(_schemaManager, e.TypeName, e.SchemaVersion, ct);
                    if (localSchema == null)
                    {
                        var remoteSchema = await _transport.GetSchemaAsync(peer, e.TypeName, e.SchemaVersion, ct);
                        if (remoteSchema != null)
                            await TryRegisterSchemaAsync(_schemaManager, remoteSchema, ct);
                    }
                }
            }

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

        private static async Task<SchemaDefinition?> TryGetSchemaAsync(
            ISchemaManager schemaManager,
            string typeName,
            int version,
            CancellationToken ct)
        {
            var t = schemaManager.GetType();

            // 1) GetSchemaAsync(string,int,CancellationToken)
            var m = t.GetMethod("GetSchemaAsync", new[] { typeof(string), typeof(int), typeof(CancellationToken) });
            if (m != null)
                return await InvokeSchemaResultAsync(schemaManager, m, new object[] { typeName, version, ct });

            // 2) GetSchemaAsync(string,int)
            m = t.GetMethod("GetSchemaAsync", new[] { typeof(string), typeof(int) });
            if (m != null)
                return await InvokeSchemaResultAsync(schemaManager, m, new object[] { typeName, version });

            // 3) GetSchema(string,int)
            m = t.GetMethod("GetSchema", new[] { typeof(string), typeof(int) });
            if (m != null)
                return m.Invoke(schemaManager, new object[] { typeName, version }) as SchemaDefinition;

            return null;
        }

        private static async Task TryRegisterSchemaAsync(
            ISchemaManager schemaManager,
            SchemaDefinition schema,
            CancellationToken ct)
        {
            var t = schemaManager.GetType();

            // 1) RegisterSchemaAsync(SchemaDefinition,CancellationToken)
            var m = t.GetMethod("RegisterSchemaAsync", new[] { typeof(SchemaDefinition), typeof(CancellationToken) });
            if (m != null)
            {
                await InvokeVoidAsync(schemaManager, m, new object[] { schema, ct });
                return;
            }

            // 2) RegisterSchemaAsync(SchemaDefinition)
            m = t.GetMethod("RegisterSchemaAsync", new[] { typeof(SchemaDefinition) });
            if (m != null)
            {
                await InvokeVoidAsync(schemaManager, m, new object[] { schema });
                return;
            }

            // 3) RegisterSchema(SchemaDefinition)
            m = t.GetMethod("RegisterSchema", new[] { typeof(SchemaDefinition) });
            if (m != null)
            {
                m.Invoke(schemaManager, new object[] { schema });
                return;
            }

            // Нет подходящего метода — тихо пропускаем
        }

        private static async Task<SchemaDefinition?> InvokeSchemaResultAsync(object target, MethodInfo method, object[] args)
        {
            var result = method.Invoke(target, args);

            if (result is Task<SchemaDefinition?> t1) return await t1;
            if (result is Task<SchemaDefinition> t2) return await t2;
            if (result is ValueTask<SchemaDefinition?> vt1) return await vt1;
            if (result is ValueTask<SchemaDefinition> vt2) return await vt2;

            return result as SchemaDefinition;
        }

        private static async Task InvokeVoidAsync(object target, MethodInfo method, object[] args)
        {
            var result = method.Invoke(target, args);

            if (result is Task t) { await t; return; }
            if (result is ValueTask vt) { await vt; return; }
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

                // ВАЖНО: сначала используем уже переданный объект из батча
                T? incomingEntity = incomingBase as T;

                // fallback: если пришел базовый SyncEntity, пробуем собрать T из Payload
                if (incomingEntity == null)
                {
                    incomingEntity = System.Text.Json.JsonSerializer.Deserialize<T>(incomingBase.Payload ?? "{}");
                    if (incomingEntity == null) continue;

                    typeof(SyncEntity).GetProperty(nameof(SyncEntity.Id))?.SetValue(incomingEntity, incomingBase.Id);
                    typeof(SyncEntity).GetProperty(nameof(SyncEntity.IsDeleted))?.SetValue(incomingEntity, incomingBase.IsDeleted);
                }

                var winner = _resolver.Resolve(local, incomingEntity);
                if (winner == null) continue;

                if (incomingBase.IsDeleted || winner.IsDeleted)
                    await _adapter.DeleteAsync(winner.Id);
                else if (local == null)
                    await _adapter.AddAsync(winner);
                else
                    await _adapter.UpdateAsync(winner);

                applied++;
            }

            await _log.MarkDeliveredAsync(batch.Id, ct);
            await _log.SaveBatchAsync(batch);

            return applied;
        }
    }
}