//! Kani proofs of the rendezvous port ladder.

use crate::crypto::rendezvous;

/// Every rung is in `1024..=32767`: above the privileged ports and below the ephemeral ranges, so
/// no ephemeral bind lands on one, whatever bytes the digest holds.
#[kani::proof]
fn every_rung_is_in_the_port_range() {
    let pair: [u8; 2] = kani::any();

    let port = rendezvous::port_of(pair);

    assert!(
        (1024..=32767).contains(&port),
        "a rung is outside 1024..=32767"
    );
    kani::cover!(port == 1024, "the lowest rung is reachable");
    kani::cover!(port == 32767, "the highest rung is reachable");
}
