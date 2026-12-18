//! Kani proofs of the dial plan of a `PeerInfo`, for every combination of its facts.

use crate::gossip::dial_plan::{DialFacts, DialPlan, LinkRoom};

/// A symbolic link state.
fn any_link() -> LinkRoom {
    let pick: u8 = kani::any();
    match pick % 3 {
        0 => LinkRoom::Linked,
        1 => LinkRoom::Full,
        _ => LinkRoom::Open,
    }
}

/// A symbolic set of facts with two small endpoint ids.
fn any_facts(own: u8, peer: u8) -> DialFacts<u8> {
    DialFacts {
        first_sighting: kani::any(),
        own,
        peer,
        link: any_link(),
        on_cooldown: kani::any(),
        blocked: kani::any(),
    }
}

/// A dial happens only for a peer that is not linked, with room for a link, off cooldown and not blocked.
#[kani::proof]
fn a_dial_needs_room_no_link_no_cooldown_no_block_and_no_deferral() {
    let own: u8 = kani::any();
    let peer: u8 = kani::any();
    let facts = any_facts(own, peer);

    let plan = DialPlan::of(&facts);

    assert_eq!(
        plan == DialPlan::Defer,
        facts.first_sighting && own > peer,
        "the plan defers on a first sighting when the own id is the higher, and on no other sighting"
    );
    if plan == DialPlan::Dial {
        assert!(
            facts.link == LinkRoom::Open && !facts.on_cooldown && !facts.blocked,
            "a dial needs room, no link, no cooldown and no block"
        );
        assert!(
            !(facts.first_sighting && own > peer),
            "the end with the higher id does not dial on a first sighting"
        );
    }
    kani::cover!(plan == DialPlan::Dial, "a dial");
    kani::cover!(plan == DialPlan::Defer, "a deferral");
    kani::cover!(
        plan == DialPlan::Hold && facts.link == LinkRoom::Linked,
        "a peer that is held because it is already linked"
    );
}

/// The two ends of a new pair with distinct ids, one first sighting each: exactly one defers, the higher id.
/// Whether the other end then dials depends on its links, so the cover shows a dial and the proof does not claim one.
#[kani::proof]
fn of_two_ends_on_a_first_sighting_exactly_one_defers() {
    let low: u8 = kani::any();
    let high: u8 = kani::any();
    kani::assume(low < high);
    let mut from_low = any_facts(low, high);
    let mut from_high = any_facts(high, low);
    from_low.first_sighting = true;
    from_high.first_sighting = true;

    let low_defers = DialPlan::of(&from_low) == DialPlan::Defer;
    let high_defers = DialPlan::of(&from_high) == DialPlan::Defer;

    assert!(
        !low_defers && high_defers,
        "the lower id never defers and the higher id always does"
    );
    kani::cover!(
        DialPlan::of(&from_low) == DialPlan::Dial,
        "the lower id dials"
    );
}
