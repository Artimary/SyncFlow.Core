namespace SyncFlow.Core.Sync;

public interface IPeerRegistry
{
    IReadOnlyCollection<Uri> GetActivePeers();
    bool RegisterPeer(Uri peer);
    bool UnregisterPeer(Uri peer);
}