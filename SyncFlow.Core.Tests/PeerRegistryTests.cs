using Microsoft.Extensions.Configuration;
using SyncFlow.Core.Sync;
using Xunit;

namespace SyncFlow.Core.Tests;

public sealed class PeerRegistryTests
{
    [Fact]
    public void RegisterPeer_AddsPeer()
    {
        var registry = CreateRegistry();

        var added = registry.RegisterPeer(new Uri("http://peer1:8080"));

        Assert.True(added);
        Assert.Single(registry.GetActivePeers());
        Assert.Contains(new Uri("http://peer1:8080"), registry.GetActivePeers());
    }

    [Fact]
    public void RegisterPeer_DuplicatePeer_IsNotAdded()
    {
        var registry = CreateRegistry();
        var peer = new Uri("http://peer1:8080");

        var first = registry.RegisterPeer(peer);
        var second = registry.RegisterPeer(peer);

        Assert.True(first);
        Assert.False(second);
        Assert.Single(registry.GetActivePeers());
    }

    [Fact]
    public void UnregisterPeer_RemovesPeer()
    {
        var registry = CreateRegistry();
        var peer = new Uri("http://peer1:8080");

        registry.RegisterPeer(peer);

        var removed = registry.UnregisterPeer(peer);

        Assert.True(removed);
        Assert.Empty(registry.GetActivePeers());
    }

    private static PeerRegistry CreateRegistry()
    {
        var config = new ConfigurationBuilder()
            .AddInMemoryCollection([])
            .Build();

        return new PeerRegistry(config);
    }
}