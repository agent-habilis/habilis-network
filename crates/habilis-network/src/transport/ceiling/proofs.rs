//! Kani proofs of the arithmetic of the ceiling, for every cap.

use crate::transport::ceiling::{self, Entry, EntryNumber, Quic, Session};

/// The target of a batch is ninety percent of the cap rounded up, and it never passes the cap and never overflows. The
/// round-up is stated without a division: the target is the least number whose ten times is at least nine times the
/// cap, so it is the number that the old product `(cap * 9).div_ceil(10)` gave where that product fits.
#[kani::proof]
fn the_batch_target_is_ninety_percent_rounded_up_and_never_overflows() {
    let cap: usize = kani::any();

    let target = ceiling::batch_target(cap);

    let cap_wide = u128::try_from(cap).expect("a usize fits a u128");
    let target_wide = u128::try_from(target).expect("a usize fits a u128");
    assert!(
        target <= cap,
        "a batch never evicts below nothing or keeps more than the cap"
    );
    assert!(
        10 * target_wide >= 9 * cap_wide,
        "the target is at least ninety percent of the cap"
    );
    assert!(
        target == 0 || 10 * (target_wide - 1) < 9 * cap_wide,
        "and the least such number: one less is under ninety percent"
    );
    kani::cover!(
        cap.checked_mul(9).is_none(),
        "a cap whose product with 9 overflows"
    );
    kani::cover!(
        cap % 10 != 0 && cap > 10,
        "a cap that is not a multiple of ten"
    );
}

/// A symbolic entry with no time: the rules under proof read only its flags.
fn any_entry() -> Entry {
    let quic: Quic = kani::any();
    let session: Session = kani::any();
    Entry {
        number: EntryNumber::default(),
        opened_at: None,
        last_use: None,
        quic,
        session,
        neighbor: kani::any(),
        rendezvous: kani::any(),
        linked: kani::any(),
        busy: kani::any(),
    }
}

/// This pins the rule `evictable` that the candidates of an admission are filtered by; that the loop over the entries
/// runs it is shown by the unit tests of the ceiling. An entry that an admission may evict, from the units or from the extras, is not a gossip neighbor, not a
/// busy peer and not the rendezvous: a neighbor is a unit that no admission takes back, a busy peer is left to
/// finish, and the rendezvous is held for ever, as a unit never and as an extra not either.
#[kani::proof]
fn an_admission_never_evicts_a_neighbor_a_busy_peer_or_the_rendezvous() {
    let entry = any_entry();

    let in_a_pool = entry.counted() || entry.extra();
    let candidate = in_a_pool && entry.evictable();

    assert_eq!(
        candidate,
        in_a_pool && !entry.neighbor && entry.busy == 0 && !entry.rendezvous,
        "an entry of a pool is a candidate of an admission exactly when it is no neighbor, no busy peer and no rendezvous"
    );
    kani::cover!(
        candidate && entry.counted(),
        "a unit that an admission may evict"
    );
    kani::cover!(
        candidate && entry.extra(),
        "an extra that an admission may evict"
    );
    kani::cover!(
        entry.rendezvous && entry.extra() && !entry.evictable(),
        "a held rendezvous that is an extra and that no admission may evict"
    );
}

/// An admission that evicted as many units as it was over the cap leaves none over it, and one that could
/// evict fewer (every other peer was busy) reports exactly the units that it could not remove.
#[kani::proof]
fn an_admission_reports_exactly_the_units_it_could_not_remove() {
    let units: usize = kani::any();
    let cap: usize = kani::any();
    let evicted: usize = kani::any();
    kani::assume(evicted <= units);
    let need = units.saturating_sub(cap);

    let over = ceiling::over_after(units, evicted, cap);

    if evicted >= need {
        assert_eq!(over, 0, "enough evictions leave no unit over the ceiling");
    } else {
        assert_eq!(
            over,
            need - evicted,
            "fewer evictions than needed leave exactly the difference over the ceiling"
        );
    }
    kani::cover!(evicted >= need && need > 0, "an admission that makes room");
    kani::cover!(
        evicted < need,
        "an admission that finds every other peer busy"
    );
}

/// A unit is free exactly when the exact count of units, reservations and claims is below the cap, with no
/// wrap for a huge count; and taking the free unit keeps the units and reservations within the cap.
#[kani::proof]
fn a_free_unit_keeps_units_and_reservations_within_the_cap() {
    let units: usize = kani::any();
    let reserved: usize = kani::any();
    let spoken_for: usize = kani::any();
    let cap: usize = kani::any();

    let free = ceiling::UnitClaims {
        units,
        reserved,
        spoken_for,
    }
    .leave_room_under(cap);

    let exact = u128::try_from(units).expect("a usize fits a u128")
        + u128::try_from(reserved).expect("a usize fits a u128")
        + u128::try_from(spoken_for).expect("a usize fits a u128");
    assert_eq!(
        free,
        exact < u128::try_from(cap).expect("a usize fits a u128"),
        "a unit is free exactly when the exact total is below the cap"
    );
    if free {
        assert!(
            u128::try_from(units).expect("a usize fits a u128")
                + u128::try_from(reserved).expect("a usize fits a u128")
                + 1
                <= u128::try_from(cap).expect("a usize fits a u128"),
            "reserving the free unit keeps units and reservations within the cap"
        );
    }
    kani::cover!(free, "a free unit");
    kani::cover!(
        !free && units.checked_add(reserved).is_none(),
        "a count that would wrap"
    );
}

/// A peer that is pinned to a multihop connection and holds no session unit and is no gossip neighbor takes no
/// unit: the pin is a connection above the ceiling, so it never makes an admission evict a peer.
#[kani::proof]
fn a_pinned_connection_takes_no_unit() {
    let mut entry = any_entry();
    entry.quic = Quic::Pinned;
    kani::assume(entry.session != Session::Unit && !entry.neighbor);

    assert!(
        !entry.counted(),
        "a pinned connection with no session unit and no neighbor is not a direct unit of the ceiling"
    );
    kani::cover!(entry.rendezvous, "a pinned rendezvous");
    kani::cover!(
        !entry.rendezvous && entry.session == Session::Extra,
        "a pinned peer with an extra session"
    );
}
