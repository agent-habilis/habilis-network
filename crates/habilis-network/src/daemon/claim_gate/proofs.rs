//! Kani proofs of the claim of the public rendezvous, for every sequence of two probes.

use crate::daemon::claim_gate::{ClaimGate, Probe, Reading};

/// A claim needs two free readings in a row: it is the verdict of a free probe that follows a free reading and
/// of nothing else, a rival or a probe with no reading never lets a claim go on, and the free reading is kept
/// after the first free probe and after nothing else.
#[kani::proof]
fn a_claim_needs_two_free_readings_in_a_row() {
    let found_rival: bool = kani::any();
    let had_a_way: bool = kani::any();
    let previous_read_free: bool = kani::any();
    let read_free = !found_rival && had_a_way;
    let probe = if found_rival {
        Probe::FoundRival
    } else if had_a_way {
        Probe::ReadFree
    } else {
        Probe::ReadNothing
    };
    let before = if previous_read_free {
        Reading::Free
    } else {
        Reading::NoneKept
    };

    let gate = ClaimGate::after(probe, before);

    assert_eq!(
        gate == ClaimGate::Claim,
        read_free && previous_read_free,
        "the claim is the second free reading in a row"
    );
    assert_eq!(
        gate == ClaimGate::StayPeer,
        found_rival,
        "a probe that finds a rival stays a peer, whatever came before it"
    );
    assert_eq!(
        gate.reading_after() == Reading::Free,
        read_free && !previous_read_free,
        "the free reading is kept after the first free probe, and any other probe starts the count again"
    );
    kani::cover!(gate == ClaimGate::Claim, "the second free reading claims");
    kani::cover!(
        gate == ClaimGate::WaitForSecondReading,
        "the first free reading waits"
    );
    kani::cover!(
        gate == ClaimGate::StayPeer && previous_read_free,
        "a rival after a free reading starts the count again"
    );
    kani::cover!(
        gate == ClaimGate::AskAgain && previous_read_free,
        "a probe with no reading after a free one starts the count again"
    );
}

/// Two probes that find no rival claim at the second one: from no free reading, the first probe keeps one and
/// the second claims, and it never claims at the first.
#[kani::proof]
fn the_second_free_probe_claims_and_the_first_does_not() {
    let first = ClaimGate::after(Probe::ReadFree, Reading::NoneKept);
    let second = ClaimGate::after(Probe::ReadFree, first.reading_after());

    assert_eq!(
        first,
        ClaimGate::WaitForSecondReading,
        "the first free probe waits"
    );
    assert_eq!(second, ClaimGate::Claim, "the second free probe claims");
    kani::cover!(
        second == ClaimGate::Claim,
        "two free probes in a row reach a claim"
    );
}
