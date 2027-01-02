//! Kani proofs of the arithmetic of the ceiling, for every cap.

use crate::transport::ceiling::standing::{Links, Place, Standing, Step};
use crate::transport::ceiling::{self, Entry, EntryNumber};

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
    Entry {
        number: EntryNumber::default(),
        opened_at: None,
        last_use: None,
        standing: kani::any(),
        neighbor: kani::any(),
        rendezvous: kani::any(),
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

/// A peer that was evicted lately is answered exactly while a place is free for it and for each answer that runs, and any
/// other peer at each count. Then the trim, which counts by [`ceiling::over_after`], ends no connection for it.
#[kani::proof]
fn a_peer_that_was_evicted_lately_is_answered_exactly_while_a_place_is_free() {
    let connections: usize = kani::any();
    let total_cap: usize = kani::any();
    let was_evicted_lately: bool = kani::any();

    let is_answered = ceiling::answers(was_evicted_lately, connections, total_cap);

    assert_eq!(
        is_answered,
        !was_evicted_lately || connections <= total_cap,
        "a peer that was evicted lately takes a free place at once, and never the place of another peer"
    );
    if was_evicted_lately && is_answered {
        assert_eq!(
            ceiling::over_after(connections, 0, total_cap),
            0,
            "the answer trims nobody"
        );
    }
    kani::cover!(
        was_evicted_lately && is_answered && connections == total_cap,
        "the last free place goes to a peer that was evicted lately"
    );
    kani::cover!(
        was_evicted_lately && !is_answered && connections > total_cap,
        "a peer that was evicted lately finds no place"
    );
    kani::cover!(
        !was_evicted_lately && is_answered && connections > total_cap,
        "a newcomer above the limit"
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

/// A pinned peer that is no gossip neighbor takes no unit, with or without a session: the pin is a connection above
/// the ceiling, so it never makes an admission evict a peer.
#[kani::proof]
fn a_pinned_connection_takes_no_unit() {
    let entry = any_entry();
    kani::assume(entry.standing.is_pinned() && !entry.neighbor);

    assert!(
        !entry.counted(),
        "a pinned peer that is no neighbor is not a direct unit of the ceiling"
    );
    kani::cover!(entry.rendezvous, "a pinned rendezvous");
    kani::cover!(
        !entry.rendezvous && entry.standing.has_session(),
        "a pinned peer with a session"
    );
}

/// The ends of both links leave nothing, in each order, so the ledger can drop the entry of the peer.
#[kani::proof]
fn the_ends_of_both_links_leave_nothing() {
    let before: Standing = kani::any();

    let quic_first = before.after(Step::QuicClosed).after(Step::SessionClosed);
    let session_first = before.after(Step::SessionClosed).after(Step::QuicClosed);

    assert_eq!(quic_first, Standing::Nothing, "the session ended last");
    assert_eq!(
        session_first,
        Standing::Nothing,
        "the connection ended last"
    );
    kani::cover!(before.is_pinned() && before.has_session(), "both, pinned");
    kani::cover!(before.is_unit(), "a peer with a unit");
}

/// A peer is a unit and an extra at the same time only as a gossip neighbor, which is a unit whatever its links hold.
/// So an extra that an admission may evict never holds a unit. This is the 1 place for that rule: a trim that can take
/// a peer with a unit must name its exception here.
#[kani::proof]
fn an_extra_that_an_admission_may_evict_holds_no_unit() {
    let entry = any_entry();

    if entry.counted() && entry.extra() {
        assert!(entry.neighbor, "a peer in both pools");
    }
    if entry.trimmable() {
        assert!(!entry.counted(), "the trim of the extras takes a unit");
    }
    kani::cover!(
        entry.counted() && entry.extra(),
        "a neighbor with an extra link"
    );
    kani::cover!(entry.trimmable(), "an extra that an admission may evict");
}

/// The links after a step are the links before it and the one that the step names. A unit comes only from a step that
/// gives one, and only an end of the last link, a demotion or a pin takes it.
#[kani::proof]
fn a_step_changes_the_link_that_it_names_and_keeps_a_unit() {
    let before: Standing = kani::any();
    let step: Step = kani::any();

    let after = before.after(step);

    let (quic, session) = match step {
        Step::QuicOpened(_) | Step::PinnedOpened => (true, before.has_session()),
        Step::SessionOpened(_) => (before.has_quic(), true),
        Step::QuicClosed => (false, before.has_session()),
        Step::SessionClosed => (before.has_quic(), false),
        Step::Promoted | Step::Demoted | Step::Unpinned => {
            (before.has_quic(), before.has_session())
        }
    };
    assert_eq!(
        (after.has_quic(), after.has_session()),
        (quic, session),
        "a step opened or closed another link"
    );
    let gives = matches!(
        step,
        Step::QuicOpened(Place::Unit) | Step::SessionOpened(Place::Unit) | Step::Promoted
    );
    if after.is_unit() {
        assert!(before.is_unit() || gives, "a unit that no step gave");
    }
    let is_repeat = (matches!(step, Step::QuicOpened(_)) && before.has_quic())
        || (matches!(step, Step::SessionOpened(_)) && before.has_session());
    if is_repeat {
        assert_eq!(after, before, "a second link of a kind changed the entry");
    }
    if before.is_unit() && !after.is_unit() {
        let takes = matches!(step, Step::Demoted | Step::PinnedOpened);
        assert!(takes || after == Standing::Nothing, "a peer lost its unit");
    }
    kani::cover!(
        !before.is_unit() && after.is_unit() && before != Standing::Nothing,
        "an extra that takes a unit"
    );
    kani::cover!(
        is_repeat && before.is_extra(),
        "a second connection or session of an extra"
    );
    kani::cover!(
        before.is_unit() && after.is_unit() && before != after,
        "a unit whose links change"
    );
    kani::cover!(
        matches!(
            before,
            Standing::Direct {
                links: Links::Both,
                ..
            }
        ) && after.is_pinned(),
        "a pin on a peer with both links"
    );
}
