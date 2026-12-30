//! The connections that the path watchers follow, and what each watcher said last.

use super::path_change::PathChange;
use super::path_kind::PathKind;

use iroh::EndpointId;
use iroh::endpoint::{Connection, WeakConnectionHandle};

use std::collections::HashMap;
#[cfg(test)]
use std::collections::HashSet;

/// The connection that a watcher follows. The handle is weak, so that the watch keeps no link open.
#[derive(Debug)]
struct Followed {
    conn_id: usize,
    handle: WeakConnectionHandle,
}

impl Followed {
    fn is_open(&self) -> bool {
        let connection = self.handle.upgrade();
        connection.is_some_and(|held| held.close_reason().is_none())
    }
}

/// The path watchers of this node, by peer.
///
/// A watch, and the report that came from it, are facts of the pair only while the followed connection is open.
/// Each question reads that at the moment it is asked, so a connection that closes needs no cleanup to be true
/// here: the pair then reads as one that has no watcher, and the admission table answers for it.
#[derive(Debug, Default)]
pub(crate) struct PathWatches {
    followed: HashMap<EndpointId, Followed>,
    reported: HashMap<EndpointId, PathKind>,
    /// The peers that a test holds as watched with no connection behind it.
    #[cfg(test)]
    assumed: HashSet<EndpointId>,
}

impl PathWatches {
    /// Follow `connection` for the pair with `peer`. Gives `false` if a watcher follows it already. A new
    /// connection starts with no report: the last one spoke for another connection.
    pub(crate) fn follow(&mut self, peer: EndpointId, connection: &Connection) -> bool {
        let conn_id = connection.stable_id();
        let known = self.followed.get(&peer);
        if known.is_some_and(|followed| followed.conn_id == conn_id) {
            return false;
        }
        let handle = connection.weak_handle();
        self.followed.insert(peer, Followed { conn_id, handle });
        self.reported.remove(&peer);
        true
    }

    /// End the watch of `peer`, and forget what it said.
    pub(crate) fn end(&mut self, peer: EndpointId) {
        self.followed.remove(&peer);
        self.reported.remove(&peer);
        #[cfg(test)]
        self.assumed.remove(&peer);
    }

    /// Record the report of a watcher. Gives `false` for the report of a connection that is replaced or closed,
    /// which says nothing about the pair.
    pub(crate) fn record(&mut self, change: PathChange) -> bool {
        let followed = self.followed.get(&change.peer);
        let counts = followed.is_some_and(|it| it.conn_id == change.conn_id && it.is_open());
        if counts {
            self.reported.insert(change.peer, change.kind);
        }
        counts
    }

    /// Whether a watcher follows an open connection of the pair with `peer`.
    pub(crate) fn is_watched(&self, peer: EndpointId) -> bool {
        #[cfg(test)]
        if self.assumed.contains(&peer) {
            return true;
        }
        self.followed.get(&peer).is_some_and(Followed::is_open)
    }

    /// The selected path that the watcher of `peer` reported last. `None` with no watcher, before its first
    /// report, and after the end of its connection.
    pub(crate) fn kind(&self, peer: EndpointId) -> Option<PathKind> {
        let ended = self.followed.get(&peer).is_some_and(|it| !it.is_open());
        self.reported.get(&peer).copied().filter(|_| !ended)
    }

    /// The peers whose watcher reported `kind` last.
    pub(crate) fn peers_on(&self, kind: PathKind) -> Vec<EndpointId> {
        let peers = self.reported.keys().copied();
        peers
            .filter(|peer| self.kind(*peer) == Some(kind))
            .collect()
    }

    /// Tests only: hold `kind` as the last report for `peer`, with no connection behind it.
    #[cfg(test)]
    pub(crate) fn assume_kind(&mut self, peer: EndpointId, kind: PathKind) {
        self.reported.insert(peer, kind);
    }

    /// Tests only: hold `peer` as watched, with no connection behind it.
    #[cfg(test)]
    pub(crate) fn assume_watch(&mut self, peer: EndpointId) {
        self.assumed.insert(peer);
    }
}
