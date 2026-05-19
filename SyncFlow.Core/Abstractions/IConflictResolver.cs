namespace SyncFlow.Core.Abstractions;

public interface IConflictResolver<T>
{
    // Local может быть null, если это Insert от другого агента
    // T Resolve(T? local, T incoming);

    // Returns resolved entity (or null) and an action describing how conflict was handled.
    (T? Result, ConflictResolutionAction Action) Resolve(T? local, T incoming);
}

public enum ConflictResolutionAction
{
    AutoResolved,
    NeedsManual,
    LocalWins,
    RemoteWins,
    AcceptIncoming = RemoteWins,
    AcceptLocal = LocalWins
}