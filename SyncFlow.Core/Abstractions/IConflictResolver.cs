using SyncFlow.Core.Models;

namespace SyncFlow.Core.Abstractions
{
    public interface IConflictResolver
    {
        ConflictResolutionResult Resolve(SyncEntity local, SyncEntity remote);
    }

    public enum ResolutionDecision
    {
        KeepLocal,
        AcceptRemote,
        Merge,
        FlagConflict
    }

    public record ConflictResolutionResult(ResolutionDecision Decision, SyncEntity? Merged = null);
}