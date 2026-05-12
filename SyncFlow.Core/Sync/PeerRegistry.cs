using System.Collections.Concurrent;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace SyncFlow.Core.Sync;

public sealed class PeerRegistry : IPeerRegistry
{
    private readonly ConcurrentDictionary<string, Uri> _peers = new(StringComparer.OrdinalIgnoreCase);
    private readonly string? _selfPeerKey;
    private readonly ILogger<PeerRegistry> _logger;

    public PeerRegistry(
        IConfiguration configuration,
        ILogger<PeerRegistry>? logger = null)
    {
        _logger = logger ?? NullLogger<PeerRegistry>.Instance;
        _selfPeerKey = TryNormalizeSelf(configuration);

        var initialPeers = configuration.GetSection("SyncFlow:Peers").Get<string[]>() ?? Array.Empty<string>();

        foreach (var peerText in initialPeers)
        {
            if (Uri.TryCreate(peerText, UriKind.Absolute, out var peer) && !IsSelfPeer(peer))
                _peers.TryAdd(Normalize(peer), peer);
        }
    }

    public IReadOnlyCollection<Uri> GetActivePeers()
        => _peers.Values.OrderBy(x => x.ToString()).ToArray();

    public bool RegisterPeer(Uri peer)
    {
        if (peer is null || !peer.IsAbsoluteUri || IsSelfPeer(peer))
            return false;

        return _peers.TryAdd(Normalize(peer), peer);
    }

    public bool UnregisterPeer(Uri peer)
    {
        if (peer is null || !peer.IsAbsoluteUri)
            return false;

        return _peers.TryRemove(Normalize(peer), out _);
    }

    private bool IsSelfPeer(Uri peer)
    {
        if (_selfPeerKey is null)
            return false;

        var normalized = Normalize(peer);
        var isSelf = string.Equals(normalized, _selfPeerKey, StringComparison.OrdinalIgnoreCase);

        if (isSelf)
        {
            _logger.LogWarning(
                "Attempted to register self-peer: {Peer} (normalized: {Normalized})",
                peer,
                normalized);
        }

        return isSelf;
    }

    private static string? TryNormalizeSelf(IConfiguration configuration)
    {
        var selfText = configuration["SyncFlow:SelfUrl"]
            ?? configuration["SyncFlow:PublicUrl"]
            ?? configuration["SyncFlow:BaseUrl"];

        if (string.IsNullOrWhiteSpace(selfText))
            return null;

        return Uri.TryCreate(selfText, UriKind.Absolute, out var self)
            ? Normalize(self)
            : null;
    }

    private static string Normalize(Uri peer)
        => $"{peer.Scheme}://{peer.Host}:{(peer.IsDefaultPort ? GetDefaultPort(peer.Scheme) : peer.Port)}";

    private static int GetDefaultPort(string scheme)
        => scheme.Equals("https", StringComparison.OrdinalIgnoreCase) ? 443 : 80;
}