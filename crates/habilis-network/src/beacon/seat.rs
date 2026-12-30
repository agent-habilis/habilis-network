use tokio::sync::oneshot;

use super::Rendezvous;

/// The beacon of this member, and the slot that waits for the closes of the beacons that it had. A
/// caller that can let go of the beacon takes both, so that no close is lost.
#[derive(Debug)]
pub(crate) struct Seat<'held> {
    pub(crate) current: &'held mut Option<Rendezvous>,
    pub(crate) closing: &'held mut Option<oneshot::Receiver<()>>,
}
