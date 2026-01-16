using System.Threading;
using System.Threading.Tasks;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.Abstractions
{
    // Абстракция транспорта (HTTP/gRPC/etc.)
    public interface ISyncTransport
    {
        Task SendAsync(string targetAgentId, ChangeBatch batch, CancellationToken ct = default);
        Task<ChangeBatch?> ReceiveAsync(string fromAgentId, CancellationToken ct = default);
    }
}