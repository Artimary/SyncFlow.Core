namespace SyncFlow.Core.Abstractions;

public interface IConflictResolver<T>
{
    // Local может быть null, если это Insert от другого агента
    T Resolve(T? local, T incoming);
}