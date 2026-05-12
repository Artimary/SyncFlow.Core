using System.Threading;
using System.Threading.Tasks;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.Abstractions
{
    // Абстракция транспорта (HTTP/gRPC/etc.)
    public interface ISyncTransport
    {
        Task<ChangeBatch?> PullAsync(Uri peerBaseUri, DateTime? since, int? limit = null, CancellationToken ct = default);
        Task<bool> PushAsync(Uri peerBaseUri, ChangeBatch batch, CancellationToken ct = default);
        Task<SchemaDefinition?> GetSchemaAsync(
            Uri peer,
            string typeName,
            int version,
            CancellationToken ct = default);
    }
}