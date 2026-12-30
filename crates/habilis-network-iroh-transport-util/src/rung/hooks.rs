//! The test hooks of the path selection: tables of the paths, rungs and remotes that a test takes away from a node.
//!
//! Compiled only with the feature `test-hooks`, which the loopback tests of the engine drive; the unit tests of this crate build
//! without it. Without the feature the same names are stubs in the parent that block nothing.

use std::collections::{HashMap, HashSet};
use std::sync::atomic;
use std::sync::atomic::Ordering;
use std::{net, sync};

use super::Rung;

static UDP_BLOCKED: atomic::AtomicBool = atomic::AtomicBool::new(false);

type PortBlocks = sync::Mutex<Option<HashMap<iroh::EndpointId, HashSet<u16>>>>;

static UDP_BLOCKED_TO: PortBlocks = sync::Mutex::new(None);

/// The ports that [`cut_udp_to`] took away, each with the endpoints that keep it.
static UDP_CUT: sync::Mutex<Option<HashMap<u16, HashSet<iroh::EndpointId>>>> =
    sync::Mutex::new(None);

static RUNGS_BLOCKED: sync::Mutex<Option<HashSet<(iroh::EndpointId, Rung)>>> =
    sync::Mutex::new(None);

static RUNGS_BLOCKED_TO: sync::Mutex<Option<HashSet<(iroh::EndpointId, Rung, iroh::EndpointId)>>> =
    sync::Mutex::new(None);

/// The pure table behind [`super::blocked`]: whether `rung` is taken from `local`, for a
/// path whose IP remote is `remote` (`None` for a path that has no IP address).
/// A block of one remote endpoint ([`block_rung_to`]) is not read here: use
/// [`is_blocked_to`] for a path that may have one.
///
/// # Panics
///
/// Panics if another thread panicked while it held a block table.
///
/// # Examples
///
/// It reads the path selection of a live connection, so the doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network_iroh_transport_util::{Rung, is_blocked};
///
/// # fn demo(local: iroh::EndpointId) -> bool {
/// is_blocked(local, Rung::Udp, None)
/// # }
/// ```
#[must_use]
pub fn is_blocked(local: iroh::EndpointId, rung: Rung, remote: Option<net::SocketAddr>) -> bool {
    is_blocked_to(local, rung, remote, None)
}

/// [`is_blocked`], and also the blocks of one remote endpoint
/// ([`block_rung_to`]): `remote_id` is the endpoint a `WebRTC` or a relay path
/// leads to (`None` for a path that has no single remote id).
///
/// # Panics
///
/// Panics if another thread panicked while it held a block table.
///
/// # Examples
///
/// It reads the block list of a live connection, so the doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network_iroh_transport_util::{Rung, is_blocked_to};
///
/// # fn demo(local: iroh::EndpointId, remote: iroh::EndpointId) -> bool {
/// is_blocked_to(local, Rung::Udp, None, Some(remote))
/// # }
/// ```
#[must_use]
pub fn is_blocked_to(
    local: iroh::EndpointId,
    rung: Rung,
    remote: Option<net::SocketAddr>,
    remote_id: Option<iroh::EndpointId>,
) -> bool {
    let rung_blocked: bool = {
        let guard = RUNGS_BLOCKED.lock().expect("rung blocks");
        guard
            .as_ref()
            .is_some_and(|blocks| blocks.contains(&(local, rung)))
    };
    if rung_blocked {
        return true;
    }
    let remote_blocked = remote_id.is_some_and(|remote_id| {
        let guard = RUNGS_BLOCKED_TO.lock().expect("rung blocks to a remote");
        guard
            .as_ref()
            .is_some_and(|blocks| blocks.contains(&(local, rung, remote_id)))
    });
    if remote_blocked {
        return true;
    }
    rung == Rung::Udp
        && (UDP_BLOCKED.load(Ordering::SeqCst)
            || remote.is_some_and(|remote| {
                let guard = UDP_BLOCKED_TO.lock().expect("udp blocks");
                let ports = guard.as_ref().and_then(|blocks| blocks.get(&local));
                ports.is_some_and(|set| set.contains(&remote.port()))
            })
            || remote.is_some_and(|remote| {
                let guard = UDP_CUT.lock().expect("udp cuts");
                let exempt: Option<&HashSet<iroh::EndpointId>> =
                    guard.as_ref().and_then(|cuts| cuts.get(&remote.port()));
                exempt.is_some_and(|set| !set.contains(&local))
            }))
}

/// Tests only: while set, no UDP path is selected, in every endpoint of the
/// process. iroh re-runs selection on its path-stat updates, so a live
/// connection leaves UDP within a few seconds and returns once it is cleared.
///
/// # Examples
///
/// It changes the block list of the test hooks for the whole process, so the doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network_iroh_transport_util::block_udp_paths;
///
/// # fn demo() {
/// block_udp_paths(false);
/// # }
/// ```
pub fn block_udp_paths(
    // true blocks every UDP path, false clears the block
    blocked: bool,
) {
    UDP_BLOCKED.store(blocked, Ordering::SeqCst);
}

/// Tests only: from now on the endpoint `local` selects no UDP path whose remote
/// port is one of `remote_ports`. It replaces the node's earlier set, and an
/// empty set clears it. Another node of the process is not affected, which is
/// what lets a test cut one group of nodes from another while each group keeps
/// its own links. iroh tells a selector the remote *address* of a path, not the
/// remote endpoint, so the key is the port: every address one endpoint binds
/// shares it, and a test names the ports of the endpoints it means.
///
/// # Panics
///
/// Panics if another thread panicked while it held the block table.
///
/// # Examples
///
/// It changes the block list of the test hooks for the whole process, so the doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network_iroh_transport_util::block_udp_to;
///
/// # fn demo(local: iroh::EndpointId) {
/// block_udp_to(local, [7000]);
/// # }
/// ```
pub fn block_udp_to(local: iroh::EndpointId, remote_ports: impl IntoIterator<Item = u16>) {
    let ports: HashSet<u16> = remote_ports.into_iter().collect();
    let mut blocks = UDP_BLOCKED_TO.lock().expect("udp blocks");
    let blocks = blocks.get_or_insert_with(HashMap::new);
    if ports.is_empty() {
        blocks.remove(&local);
    } else {
        blocks.insert(local, ports);
    }
}

/// Tests only: from now on no endpoint of the process selects a UDP path whose remote port
/// is one of `remote_ports`, but the endpoints of `exempt`. [`block_udp_to`] names the endpoint
/// that loses the paths, so it cannot name one that does not exist yet. This cut covers it: a
/// node that starts later loses the paths too. [`restore_udp_to`] ends it.
///
/// # Panics
///
/// Panics if another thread panicked while it held the block table.
///
/// # Examples
///
/// It changes the block list of the test hooks for the whole process, so the doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network_iroh_transport_util::{cut_udp_to, restore_udp_to};
///
/// # fn demo(keeper: iroh::EndpointId) {
/// cut_udp_to(&[7000], [keeper]);
/// restore_udp_to(&[7000]);
/// # }
/// ```
pub fn cut_udp_to(remote_ports: &[u16], exempt: impl IntoIterator<Item = iroh::EndpointId>) {
    let keepers: HashSet<iroh::EndpointId> = exempt.into_iter().collect();
    let mut cuts = UDP_CUT.lock().expect("udp cuts");
    let cuts = cuts.get_or_insert_with(HashMap::new);
    for port in remote_ports {
        cuts.insert(*port, keepers.clone());
    }
}

/// Tests only: end the [`cut_udp_to`] of `remote_ports`.
///
/// # Panics
///
/// Panics if another thread panicked while it held the block table.
///
/// # Examples
///
/// See [`cut_udp_to`].
///
/// ```no_run
/// use habilis_network_iroh_transport_util::restore_udp_to;
///
/// restore_udp_to(&[7000]);
/// ```
pub fn restore_udp_to(remote_ports: &[u16]) {
    let mut cuts = UDP_CUT.lock().expect("udp cuts");
    let cuts = cuts.get_or_insert_with(HashMap::new);
    for port in remote_ports {
        cuts.remove(port);
    }
}

/// Tests only: while `blocked`, the endpoint `local` selects no path of `rung`,
/// whoever the remote is. With [`block_udp_to`] it takes a node down the ladder
/// one rung at a time, so a test can show each step. A path of a custom
/// transport carries no remote id that a selector can read for multihop, so a
/// rung is blocked whole, and another node of the process is not affected.
///
/// # Panics
///
/// Panics if another thread panicked while it held the block table.
///
/// # Examples
///
/// It changes the block list of the test hooks for the whole process, so the doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network_iroh_transport_util::{Rung, block_rung};
///
/// # fn demo(local: iroh::EndpointId) {
/// block_rung(local, Rung::Udp, false);
/// # }
/// ```
pub fn block_rung(
    local: iroh::EndpointId,
    rung: Rung,
    // true blocks the rung for local, false clears it
    blocked: bool,
) {
    let mut blocks = RUNGS_BLOCKED.lock().expect("rung blocks");
    let blocks = blocks.get_or_insert_with(HashSet::new);
    if blocked {
        blocks.insert((local, rung));
    } else {
        blocks.remove(&(local, rung));
    }
}

/// Tests only: while `blocked`, the endpoint `local` selects no path of `rung`
/// that leads to the endpoint `remote`, and keeps the same rung to every other
/// remote. It is [`block_rung`] for one remote, which a test needs to cut one pair
/// of a group of nodes. Only a `WebRTC` path and a relay path name their remote in
/// their address ([`crate::remote_id_of`]), so only those two rungs are blocked this way:
/// the block of any other rung has no effect.
///
/// # Panics
///
/// Panics if another thread panicked while it held the block table.
///
/// # Examples
///
/// It changes the block list of the test hooks for the whole process, so the doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network_iroh_transport_util::{Rung, block_rung_to};
///
/// # fn demo(local: iroh::EndpointId, remote: iroh::EndpointId) {
/// block_rung_to(local, Rung::Udp, remote, false);
/// # }
/// ```
pub fn block_rung_to(
    local: iroh::EndpointId,
    rung: Rung,
    remote: iroh::EndpointId,
    // true blocks the rung from local to remote, false clears it
    blocked: bool,
) {
    let mut blocks = RUNGS_BLOCKED_TO.lock().expect("rung blocks to a remote");
    let blocks = blocks.get_or_insert_with(HashSet::new);
    if blocked {
        blocks.insert((local, rung, remote));
    } else {
        blocks.remove(&(local, rung, remote));
    }
}
