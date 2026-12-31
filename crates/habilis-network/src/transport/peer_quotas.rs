//! The places that the frames of 1 peer can hold at once, over all its connections.

use std::collections::HashMap;
use std::sync::Arc;

use iroh::EndpointId;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// A quota of places for each peer with an open connection. A clone is the same table. A peer is in
/// the table from its first [`Self::join`] until the last [`PeerQuota`] of it is dropped, so the
/// table does not grow with peers that are gone.
#[derive(Debug, Clone)]
pub(super) struct PeerQuotas {
    places: usize,
    // Shared by the acceptor and the quota of each open connection, which leaves the table on drop.
    peers: Arc<parking_lot::Mutex<HashMap<EndpointId, Peer>>>,
}

#[derive(Debug)]
struct Peer {
    // Shared by the quota of each connection of the peer and by the frames that wait for a place.
    places: Arc<Semaphore>,
    connections: usize,
}

/// The hold of 1 connection on the quota of its peer.
#[derive(Debug)]
#[must_use = "a dropped quota leaves the table at once"]
pub(super) struct PeerQuota {
    quotas: PeerQuotas,
    peer: EndpointId,
    // The semaphore of the entry of the peer.
    places: Arc<Semaphore>,
}

impl PeerQuotas {
    /// A table in which each peer has `places` places.
    pub(super) fn new(places: usize) -> Self {
        Self {
            places,
            // Shared by the clones of the table.
            peers: Arc::new(parking_lot::Mutex::new(HashMap::new())),
        }
    }

    /// The quota of `peer`, for 1 more connection of it.
    pub(super) fn join(&self, peer: EndpointId) -> PeerQuota {
        let mut peers = self.peers.lock();
        let entry = peers.entry(peer).or_insert_with(|| Peer {
            // Shared by the connections of this peer.
            places: Arc::new(Semaphore::new(self.places)),
            connections: 0,
        });
        entry.connections += 1;
        PeerQuota {
            quotas: self.clone(),
            peer,
            places: Arc::clone(&entry.places),
        }
    }

    /// The peers in the table.
    #[cfg(test)]
    pub(super) fn peers(&self) -> usize {
        self.peers.lock().len()
    }

    /// The connections of `peer` in the table.
    #[cfg(test)]
    pub(super) fn connections(&self, peer: EndpointId) -> usize {
        let peers = self.peers.lock();
        peers.get(&peer).map_or(0, |entry| entry.connections)
    }
}

impl PeerQuota {
    /// The place of 1 frame, as soon as the peer has one free. It is free again when the permit is
    /// dropped. The future keeps no borrow of this quota.
    pub(super) fn place(
        &self,
    ) -> impl Future<Output = Option<OwnedSemaphorePermit>> + Send + 'static {
        let places = Arc::clone(&self.places);
        async move { places.acquire_owned().await.ok() }
    }
}

impl Drop for PeerQuota {
    fn drop(&mut self) {
        let mut peers = self.quotas.peers.lock();
        let Some(entry) = peers.get_mut(&self.peer) else {
            return;
        };
        entry.connections -= 1;
        if entry.connections == 0 {
            peers.remove(&self.peer);
        }
    }
}
