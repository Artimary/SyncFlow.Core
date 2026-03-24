using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace SyncFlow.Core.Providers
{
    public class FileChangeLogStore : IChangeLogStore
    {
        private readonly string _changeLogPath;
        private readonly string _cursorsPath;
        private readonly string _appliedOpsPath;
        private readonly string _deliveryPath;

        public FileChangeLogStore(string basePath)
        {
            var directory = Path.GetDirectoryName(basePath) ?? Directory.GetCurrentDirectory();
            Directory.CreateDirectory(directory);

            _changeLogPath = Path.Combine(directory, "changes.ndjson");
            _cursorsPath = Path.Combine(directory, "cursors.json");
            _appliedOpsPath = Path.Combine(directory, "applied.txt");
            _deliveryPath = Path.Combine(directory, "delivered.ndjson");
        }

        public async Task AppendAsync(ChangeOperation operation, CancellationToken cancellationToken = default)
        {
            var json = JsonSerializer.Serialize(operation);
            await File.AppendAllLinesAsync(_changeLogPath, new[] { json }, cancellationToken);
        }

        public async Task<IEnumerable<ChangeOperation>> GetChangesSinceAsync(SyncCursor cursor, int limit = 100, CancellationToken cancellationToken = default)
        {
            if (!File.Exists(_changeLogPath))
                return Enumerable.Empty<ChangeOperation>();

            var operations = new List<ChangeOperation>();

            foreach (var line in await File.ReadAllLinesAsync(_changeLogPath, cancellationToken))
            {
                if (string.IsNullOrWhiteSpace(line)) continue;

                try
                {
                    var op = JsonSerializer.Deserialize<ChangeOperation>(line);
                    if (op != null && op.Timestamp > cursor.LastSyncTime)
                    {
                        operations.Add(op);
                        if (operations.Count >= limit) break;
                    }
                }
                catch
                {
                    // Игнорируем поврежденные строки
                }
            }

            return operations;
        }

        public async Task<SyncCursor?> GetCursorAsync(string agentId, CancellationToken cancellationToken = default)
        {
            if (!File.Exists(_cursorsPath))
                return null;

            var json = await File.ReadAllTextAsync(_cursorsPath, cancellationToken);
            var cursors = JsonSerializer.Deserialize<Dictionary<string, SyncCursor>>(json);

            return cursors?.TryGetValue(agentId, out var cursor) == true ? cursor : null;
        }

        public async Task SetCursorAsync(string agentId, SyncCursor cursor, CancellationToken cancellationToken = default)
        {
            var cursors = new Dictionary<string, SyncCursor>();

            if (File.Exists(_cursorsPath))
            {
                var json = await File.ReadAllTextAsync(_cursorsPath, cancellationToken);
                cursors = JsonSerializer.Deserialize<Dictionary<string, SyncCursor>>(json) ?? new();
            }

            cursors[agentId] = cursor;

            var updatedJson = JsonSerializer.Serialize(cursors, new JsonSerializerOptions { WriteIndented = true });
            await File.WriteAllTextAsync(_cursorsPath, updatedJson, cancellationToken);
        }

        public async Task<bool> HasAppliedAsync(Guid operationId, CancellationToken cancellationToken = default)
        {
            if (!File.Exists(_appliedOpsPath))
                return false;

            var appliedIds = new HashSet<string>(await File.ReadAllLinesAsync(_appliedOpsPath, cancellationToken));
            return appliedIds.Contains(operationId.ToString());
        }

        public async Task MarkDeliveredAsync(Guid operationId, string targetAgentId, CancellationToken cancellationToken = default)
        {
            // Отмечаем операцию как примененную
            await File.AppendAllLinesAsync(_appliedOpsPath, new[] { operationId.ToString() }, cancellationToken);

            // Записываем факт доставки
            var record = JsonSerializer.Serialize(new { operationId, targetAgentId, timestamp = DateTime.UtcNow });
            await File.AppendAllLinesAsync(_deliveryPath, new[] { record }, cancellationToken);
        }
    }
}