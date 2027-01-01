//! The offer side of a node that runs no mesh: 1 attempt per peer at a time.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use habilis_network_iroh_webrtc_transport::WebRtcHandle;
use iroh::address_lookup::memory::MemoryLookup;
use iroh::{Endpoint, EndpointAddr, EndpointId};
use n0_future::task;
use parking_lot::Mutex;
use tokio::sync;

use super::dial_signal;
use super::ice_profile::IceProfile;
use crate::lookup::EndpointError;

/// The most peers that one dialer has in work at a time. A dial to one more is refused.
const MAX_PEERS_IN_WORK: usize = 64;

/// Offers `WebRTC` sessions to peers, for a node that runs no mesh.
///
/// A peer that holds a session of ours takes a new offer as the proof that our half of it is
/// gone, and drops the session with every stream on it. So a dialer offers only when it holds no
/// session, and it makes 1 attempt per peer at a time: a second caller waits and takes the
/// session of the first. The mesh has the same rule in its admission table.
///
/// The clones of a dialer share that rule.
///
/// # Examples
///
/// It opens a session to a peer. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::iroh::{Endpoint, EndpointAddr};
/// use habilis_network::net::{EndpointError, address_book};
/// use habilis_network::net::direct::{IceProfile, SessionDialer, WebRtcHandle};
///
/// # async fn demo(endpoint: Endpoint, peer: EndpointAddr, handle: WebRtcHandle, ice: IceProfile) -> Result<(), EndpointError> {
/// let book = address_book(&endpoint);
/// let dialer = SessionDialer::new(endpoint, book, handle, ice);
/// dialer.ensure_session(peer).await
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct SessionDialer {
    endpoint: Endpoint,
    book: MemoryLookup,
    handle: WebRtcHandle,
    ice: IceProfile,
    // The clones of a dialer and the attempts that run share the table.
    in_work: Arc<PeersInWork>,
}

impl SessionDialer {
    /// A dialer that offers from `endpoint`, attaches to `handle`, and puts the address of a
    /// session into `book`.
    #[must_use]
    pub fn new(
        endpoint: Endpoint,
        book: MemoryLookup,
        handle: WebRtcHandle,
        ice: IceProfile,
    ) -> Self {
        Self {
            endpoint,
            book,
            handle,
            ice,
            in_work: Arc::default(),
        }
    }

    /// Return once the node holds a session with `peer`, and offer one if it holds none.
    ///
    /// A caller that waits for the attempt of another takes its session, and makes its own
    /// attempt if that one failed. A dropped call waits no more. An attempt that has started
    /// runs to its end, because the peer is in the middle of it: the next caller takes its result.
    ///
    /// # Errors
    /// The signalling dial fails, the peer refuses, the negotiation does not complete before the
    /// deadline, or too many peers are in work.
    pub async fn ensure_session(&self, peer: EndpointAddr) -> Result<(), EndpointError> {
        let remote = peer.id;
        if self.handle.has_session(&remote) {
            return Ok(());
        }
        let place = PeersInWork::enter(&self.in_work, remote).ok_or_else(|| {
            EndpointError::internal(anyhow::anyhow!(
                "{MAX_PEERS_IN_WORK} peers are in work: no session to {remote} is offered"
            ))
        })?;
        let turn = Arc::clone(&place.turn).lock_owned().await;
        if self.handle.has_session(&remote) {
            return Ok(());
        }
        let dialer = self.clone();
        // A task of its own, so that a caller that goes away does not cut an offer that the peer
        // is answering: the peer would refuse the next one until it gave the first one up.
        task::spawn(async move {
            let _held = (turn, place);
            Box::pin(dial_signal::dial_signal(
                &dialer.endpoint,
                &dialer.book,
                peer,
                &dialer.handle,
                dialer.ice,
            ))
            .await
        })
        .await
        .map_err(|error| EndpointError::Internal(error.into()))?
    }
}

/// The peers that a caller of the dialer works on. An entry goes with its last caller.
#[derive(Debug, Default)]
struct PeersInWork {
    peers: Mutex<HashMap<EndpointId, Peer>>,
}

#[derive(Debug)]
struct Peer {
    // The attempts to a peer take turns, and the turn moves into the task of the attempt.
    turn: Arc<sync::Mutex<()>>,
    holders: usize,
}

/// The place of one caller, or of one attempt, in the entry of a peer.
struct Place {
    // The table outlives the caller when an attempt holds the place.
    table: Arc<PeersInWork>,
    remote: EndpointId,
    // The same lock as the entry has, to wait on with no lock on the table.
    turn: Arc<sync::Mutex<()>>,
}

impl PeersInWork {
    /// A place for `remote`, or `None` when the table is full of other peers.
    fn enter(table: &Arc<Self>, remote: EndpointId) -> Option<Place> {
        let mut peers = table.peers.lock();
        let full = peers.len() >= MAX_PEERS_IN_WORK;
        let peer = match peers.entry(remote) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(_) if full => return None,
            Entry::Vacant(entry) => entry.insert(Peer {
                // Shared with every place of the peer.
                turn: Arc::default(),
                holders: 0,
            }),
        };
        peer.holders += 1;
        Some(Place {
            table: Arc::clone(table),
            remote,
            turn: Arc::clone(&peer.turn),
        })
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut peers = self.table.peers.lock();
        if let Entry::Occupied(mut entry) = peers.entry(self.remote) {
            entry.get_mut().holders -= 1;
            if entry.get().holders == 0 {
                entry.remove();
            }
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;
