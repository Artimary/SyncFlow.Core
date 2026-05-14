using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using SyncFlow.Core.Models;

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
            e.EventId,
            e.EntityId,
            e.TypeName,
            e.Operation,
            e.SchemaVersion,
            e.Payload,
            e.AgentId,
            e.OccurredAtUtc,
            e.PrevHash
        });

        return Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(raw)));
    }
}

/// <summary>
/// Shadow-mode factory for building immutable SyncEvent instances from SyncEntity changes.
/// Chain scope: per EntityId stream.
/// </summary>
public static class SyncEventFactory
{
    public static SyncEvent FromChange(
        SyncEntity change,
        ChangeOperation operation,
        string agentId,
        string prevHash)
    {
        var draft = new SyncEvent
        {
            EventId = Guid.NewGuid(),
            EntityId = change.Id,
            TypeName = change.TypeName,
            Operation = operation,
            SchemaVersion = change.SchemaVersion,
            Payload = Encoding.UTF8.GetString(change.PayloadUtf8),
            AgentId = string.IsNullOrWhiteSpace(agentId) ? "unknown" : agentId,
            OccurredAtUtc = change.UpdatedAt == default ? DateTime.UtcNow : change.UpdatedAt,
            PrevHash = prevHash ?? string.Empty,
            Hash = string.Empty
        };

        return draft with { Hash = SyncEvent.ComputeHash(draft) };
    }
}