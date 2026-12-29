//! Kani proofs of the claim of the public rendezvous, for every sequence of two probes.

use crate::daemon::claim_gate::{ClaimGate, Probe, Reading};

/// Any answer of a probe.
fn any_probe() -> Probe {
    match kani::any_where(|kind: &u8| *kind < 5) {
        0 => Probe::FoundRival,
        1 => Probe::ReadFree,
        2 => Probe::Refused,
        3 => Probe::RefusedLongEnough,
        _ => Probe::ReadNothing,
    }
}

/// A claim follows two free readings in a row or refusals for long enough, and nothing else. A rival never lets
/// a claim go on, and the free reading is kept after the first free probe and after nothing else.
#[kani::proof]
fn a_claim_needs_two_free_readings_in_a_row_or_long_refusals() {
    let probe = any_probe();
    let previous_read_free: bool = kani::any();
    let before = if previous_read_free {
        Reading::Free
    } else {
        Reading::NoneKept
    };

    let gate = ClaimGate::after(probe, before);

    assert_eq!(
        gate == ClaimGate::Claim,
        (probe == Probe::ReadFree && previous_read_free) || probe == Probe::RefusedLongEnough,
        "the claim is the second free reading in a row, or refusals for long enough"
    );
    assert_eq!(
        gate == ClaimGate::StayPeer,
        probe == Probe::FoundRival,
        "a probe that finds a rival stays a peer, whatever came before it"
    );
    assert_eq!(
        gate == ClaimGate::ProbeAgain,
        probe == Probe::Refused || probe == Probe::ReadNothing,
        "a refused dial or a probe with no reading probes again, whatever came before it"
    );
    assert_eq!(
        gate.reading_after() == Reading::Free,
        probe == Probe::ReadFree && !previous_read_free,
        "the free reading is kept after the first free probe, and every other answer starts the count again"
    );
    kani::cover!(
        gate == ClaimGate::Claim && probe == Probe::ReadFree,
        "the second free reading claims"
    );
    kani::cover!(
        gate == ClaimGate::WaitForSecondReading,
        "the first free reading waits"
    );
    kani::cover!(
        gate == ClaimGate::StayPeer && previous_read_free,
        "a rival after a free reading starts the count again"
    );
    kani::cover!(
        gate == ClaimGate::ProbeAgain && previous_read_free,
        "a refusal after a free reading starts the count again"
    );
    kani::cover!(
        gate == ClaimGate::ProbeAgain && probe == Probe::ReadNothing && previous_read_free,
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
