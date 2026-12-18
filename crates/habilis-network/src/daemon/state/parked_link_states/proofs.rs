//! Kani proofs of the park of the link vectors that wait for the proof of their signer.

use std::time::Duration;

use crate::daemon::state::parked_link_states::{Parked, ParkedLinkStates};
use crate::util::moment::Moment;
use crate::util::table::Table;
use crate::util::table::vec_table::VecTable;

/// A second on a clock that starts at zero, so a proof needs no `Instant`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Second(u8);

impl Moment for Second {
    fn since(self, earlier: Self) -> Duration {
        Duration::from_secs(u64::from(self.0.saturating_sub(earlier.0)))
    }
}

/// A park of two signers (`u8`) with a vector (`u8`), and a wait of ten seconds.
type Park = ParkedLinkStates<u8, u8, Second, VecTable<u8, Parked<u8, Second>>>;

const TTL: Duration = Duration::from_secs(10);

/// The park never holds more than its cap, and a vector of a new signer at the cap displaces nobody: it is
/// refused, and the signers that wait still wait with their vectors.
#[kani::proof]
#[kani::unwind(6)]
fn a_new_signer_at_the_cap_is_refused_and_displaces_nobody() {
    let mut park = Park::with_limits(2, TTL);
    let (first, second): (u8, u8) = (kani::any(), kani::any());
    let third: u8 = kani::any();
    let now = Second(kani::any());
    assert!(park.park_at(0, first, now), "the first signer is kept");
    assert!(park.park_at(1, second, now), "the second signer is kept");

    let kept = park.park_at(2, third, now);

    assert!(!kept, "a third signer at the cap is refused");
    assert_eq!(
        park.take(&0),
        Some(first),
        "the first still waits with its vector"
    );
    assert_eq!(
        park.take(&1),
        Some(second),
        "the second still waits with its vector"
    );
    assert_eq!(park.take(&2), None, "the refused signer waits for nothing");
    kani::cover!(!kept, "a refusal at the cap is reachable");
}

/// A vector that replaces another of its signer is kept, takes the place of the older one, and keeps the time
/// of the first: the slot is not renewed, and the cap is not touched by a signer that already waits.
#[kani::proof]
#[kani::unwind(6)]
fn a_replacing_vector_takes_the_place_and_keeps_the_first_time() {
    let mut park = Park::with_limits(1, TTL);
    let signer: u8 = kani::any();
    let (old, new): (u8, u8) = (kani::any(), kani::any());
    let first_at = Second(kani::any());
    let later = Second(kani::any_where(|second: &u8| *second >= first_at.0));
    assert!(
        park.park_at(signer, old, first_at),
        "the first vector is kept"
    );

    let kept = park.park_at(signer, new, later);

    assert!(kept, "a signer that already waits is kept even at the cap");
    let waiting = park.by_signer.get(&signer).copied();
    assert_eq!(
        waiting.map(|parked| parked.since),
        Some(first_at),
        "the time of the first vector stays"
    );
    assert_eq!(
        waiting.map(|parked| parked.vector),
        Some(new),
        "the newer vector waits"
    );
    kani::cover!(later.0 > first_at.0, "a later replacement is reachable");
}

/// A vector is dropped exactly when it waited longer than the wait since its FIRST vector: a signer that sends
/// again does not renew its slot, and a vector that waited less stays.
#[kani::proof]
#[kani::unwind(6)]
fn a_vector_is_dropped_exactly_when_it_waited_longer_than_the_wait_since_its_first() {
    let mut park = Park::with_limits(2, TTL);
    let first_at = Second(kani::any());
    let again_at = Second(kani::any_where(|second: &u8| *second >= first_at.0));
    let now = Second(kani::any_where(|second: &u8| *second >= again_at.0));
    assert!(park.park_at(0, 1, first_at), "the vector is kept");
    assert!(park.park_at(0, 2, again_at), "the same signer sends again");

    park.expire(now);

    let waits = park.by_signer.get(&0).is_some();
    assert_eq!(
        waits,
        now.since(first_at) <= TTL,
        "the wait counts from the first vector, not from the last"
    );
    kani::cover!(
        waits && again_at.0 > first_at.0,
        "a renewal that does not count is reachable"
    );
    kani::cover!(
        !waits && now.since(again_at) <= TTL,
        "a vector dropped though the last one is young is reachable"
    );
}
