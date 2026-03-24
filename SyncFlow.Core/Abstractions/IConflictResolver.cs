using SyncFlow.Core.Models;

namespace SyncFlow.Core.Abstractions
{
    public interface IConflictResolver<T> where T : SyncEntity
    {
        T Resolve(T? local, T incoming);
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