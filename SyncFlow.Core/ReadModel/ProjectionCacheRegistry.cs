using System.Collections.Concurrent;
using System.Runtime.CompilerServices;

namespace SyncFlow.Core.ReadModel;

public interface IProjectionCache
{
    Task InitializeAsync(CancellationToken ct = default);
    Task SyncFromChangeLogAsync(string agentId, CancellationToken ct = default);
}

internal static class ProjectionCacheRegistry
{
    private static readonly ConcurrentDictionary<int, WeakReference<IProjectionCache>> _caches = new();

    public static void Register(IProjectionCache cache)
    {
        var key = RuntimeHelpers.GetHashCode(cache);
        _caches[key] = new WeakReference<IProjectionCache>(cache);
    }

    public static IReadOnlyCollection<IProjectionCache> GetLiveCaches()
    {
        var result = new List<IProjectionCache>();

        foreach (var kv in _caches.ToArray())
        {
            if (kv.Value.TryGetTarget(out var cache))
            {
                result.Add(cache);
            }
            else
            {
                _caches.TryRemove(kv.Key, out _);
            }
        }

        return result;
    }
}