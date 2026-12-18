//! Kani proofs of the silence of a quiet peer, for every instant and every suspend.

use std::time::Duration;

use crate::daemon::state::quiet_book::{QuietPhase, QuietSpell};

/// The span between two small instants.
fn elapsed(now: u8, at: u8) -> Duration {
    Duration::from_secs(u64::from(now.saturating_sub(at)))
}

/// A suspend adds exactly its span to the silence, and nothing else: the silence of an aged peer is the silence it
/// had plus the span, and it never shrinks. Time passing makes the silence longer or equal.
#[kani::proof]
fn a_suspend_adds_its_span_to_the_silence_and_silence_never_shrinks() {
    let since: u8 = kani::any();
    let now: u8 = kani::any();
    let later: u8 = kani::any();
    kani::assume(later >= now);
    let missed_seconds: u8 = kani::any();
    let missed = Duration::from_secs(u64::from(missed_seconds));
    // A spell that a suspend aged already: the second suspend adds to it, and a replace would erase the first.
    let first_seconds: u8 = kani::any();
    let spell = QuietSpell {
        since,
        aged: Duration::from_secs(u64::from(first_seconds)),
    };

    let aged = spell.aged_by(missed);

    assert_eq!(
        aged.silence(now, elapsed),
        spell.silence(now, elapsed) + missed,
        "a suspend adds its span to the silence"
    );
    assert!(
        spell.silence(later, elapsed) >= spell.silence(now, elapsed),
        "silence does not shrink as time passes"
    );
    assert_eq!(
        aged.since, since,
        "a suspend moves no instant: the last-heard instant stays"
    );
    kani::cover!(
        missed_seconds > 0 && now > since,
        "a suspend on a peer that was silent already"
    );
    kani::cover!(first_seconds > 0 && missed_seconds > 0, "a second suspend");
    kani::cover!(later > now, "time that passes");
}

/// A peer lapses exactly when its silence passes the TTL, and a peer that lapsed stays lapsed as time passes: only a
/// frame, which ends the spell, brings it back to the roster.
#[kani::proof]
fn a_peer_lapses_exactly_past_the_ttl_and_stays_lapsed_as_time_passes() {
    let since: u8 = kani::any();
    let now: u8 = kani::any();
    let later: u8 = kani::any();
    kani::assume(later >= now);
    let ttl_seconds: u8 = kani::any();
    let missed_seconds: u8 = kani::any();
    let ttl = Duration::from_secs(u64::from(ttl_seconds));
    let spell = QuietSpell::begun(since).aged_by(Duration::from_secs(u64::from(missed_seconds)));

    let phase = QuietPhase::of(spell.silence(now, elapsed), ttl);
    let then = QuietPhase::of(spell.silence(later, elapsed), ttl);

    assert_eq!(
        phase == QuietPhase::Lapsed,
        spell.silence(now, elapsed) > ttl,
        "lapsed exactly when the silence passes the TTL"
    );
    if phase == QuietPhase::Lapsed {
        assert_eq!(
            then,
            QuietPhase::Lapsed,
            "a lapsed peer stays lapsed as time passes"
        );
    }
    kani::cover!(phase == QuietPhase::Lapsed, "a lapsed peer");
    kani::cover!(
        phase == QuietPhase::Quiet && then == QuietPhase::Lapsed,
        "a peer that lapses later"
    );
}
