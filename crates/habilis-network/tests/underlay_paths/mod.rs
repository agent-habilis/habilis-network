//! What the tests that block a path of the multihop underlay share: the underlay selects again.

use habilis_network::membership::{Membership, Request, Ticks};

/// Make the underlay of each member select its paths again, after a test changed its blocks. iroh
/// selects again only on a path event, and a block is no event.
///
/// # Panics
/// The event loop of a member stopped.
pub(crate) async fn reselect(members: &[&Membership]) {
    for member in members {
        member
            .request(|reply| Request::Ticks(Ticks::ReselectUnderlay { reply }))
            .await
            .expect("the loop answers");
    }
}
