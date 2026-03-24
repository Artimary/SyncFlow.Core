using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace SyncFlow.Core.Models;

public sealed record SyncEvent
{
    public Guid EventId { get; init; } = Guid.NewGuid();
    public Guid EntityId { get; init; }
    public string TypeName { get; init; } = string.Empty;
    public ChangeOperation Operation { get; init; }
    public int SchemaVersion { get; init; } = 1;
    public string Payload { get; init; } = "{}";
    public string AgentId { get; init; } = string.Empty;
    public DateTime OccurredAtUtc { get; init; } = DateTime.UtcNow;

    // Для неизменяемости журнала (цепочка хешей)
    public string PrevHash { get; init; } = string.Empty;
    public string Hash { get; init; } = string.Empty;

    public static string ComputeHash(SyncEvent e)
    {
        var raw = JsonSerializer.Serialize(new
        {
            e.EventId, e.EntityId, e.TypeName, e.Operation, e.SchemaVersion, e.Payload, e.AgentId, e.OccurredAtUtc, e.PrevHash
        });
        return Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(raw)));
    }
}