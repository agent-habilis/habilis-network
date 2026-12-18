//! Kani proofs of the wait between two rival probes.

use std::time::Duration;

use crate::daemon::probe_backoff::{self, ProbeBackoff};
use crate::util::moment::Moment;
use crate::util::tuning::HEAL_PROBE_BACKOFF_MAX;

/// A second on a clock that starts at zero, so a proof needs no `Instant`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Second(u8);

impl Moment for Second {
    fn since(self, earlier: Self) -> Duration {
        Duration::from_secs(u64::from(self.0.saturating_sub(earlier.0)))
    }
}

/// A heal interval of the proof: one to a thousand seconds.
fn any_base() -> Duration {
    Duration::from_secs(kani::any_where(|secs: &u64| (1..=1000).contains(secs)))
}

/// The wait that a probe finding the rival earns is the heal interval for the first, never past eight
/// intervals or the longest wait, never under the first wait, and never shrinks as the probes in a row go on.
#[kani::proof]
fn the_wait_of_a_rival_never_shrinks_and_never_passes_eight_bases_or_the_longest_wait() {
    let base = any_base();
    let rivals: u32 = kani::any();
    let more: u32 = kani::any_where(|more: &u32| *more >= rivals);

    let wait = probe_backoff::wait_after(base, rivals);
    let later = probe_backoff::wait_after(base, more);

    assert!(
        wait <= later,
        "a wait never shrinks while the rival is found"
    );
    let longest = HEAL_PROBE_BACKOFF_MAX.min(base * 8);
    if rivals < 3 {
        assert_eq!(
            probe_backoff::wait_after(base, rivals + 1),
            (wait * 2).min(longest),
            "each rival in a row doubles the wait, up to the longest"
        );
    }
    assert!(wait <= HEAL_PROBE_BACKOFF_MAX, "no wait passes the longest");
    assert!(wait <= base * 8, "no wait passes eight heal intervals");
    assert_eq!(
        probe_backoff::wait_after(base, 0),
        base.min(HEAL_PROBE_BACKOFF_MAX),
        "the first wait is one heal interval"
    );
    kani::cover!(
        wait == base * 8,
        "the longest of eight intervals is reachable"
    );
    kani::cover!(
        wait == HEAL_PROBE_BACKOFF_MAX && base * 8 > HEAL_PROBE_BACKOFF_MAX,
        "the cap of the longest wait is reachable"
    );
}

/// After a probe that found the rival no probe starts on the heal tick until the wait has passed, and then one
/// may; a probe that read the rendezvous free holds nothing back and starts the waits over.
#[kani::proof]
#[kani::unwind(4)]
fn a_probe_waits_after_a_rival_and_a_free_reading_holds_nothing_back() {
    let base = any_base();
    let mut backoff: ProbeBackoff<Second> = ProbeBackoff::default();
    let now = Second(kani::any());
    let later = Second(kani::any_where(|second: &u8| *second >= now.0));
    let free: bool = kani::any();
    assert!(backoff.due(now), "a probe may start before any verdict");

    backoff.note_verdict_with(!free, now, base, |wait| wait);

    if free {
        assert!(backoff.due(now), "a free reading holds nothing back");
    } else {
        let wait = probe_backoff::wait_after(base, 0);
        assert_eq!(
            backoff.due(later),
            later.since(now) >= wait,
            "a probe starts once the wait has passed"
        );
        assert!(
            !backoff.due(now) || wait.is_zero(),
            "no probe starts at once after a rival"
        );
    }
    kani::cover!(
        !free && backoff.due(later),
        "a probe after the wait is reachable"
    );
    kani::cover!(
        !free && !backoff.due(later),
        "a probe held back is reachable"
    );
}

/// A free reading starts the waits over: after any number of rivals in a row, the wait of the next rival is the first
/// again, so the second free reading that a claim needs comes at the next heal tick.
#[kani::proof]
#[kani::unwind(5)]
fn a_free_reading_starts_the_waits_over() {
    let base = any_base();
    let mut backoff: ProbeBackoff<Second> = ProbeBackoff::default();
    let now = Second(0);
    for _ in 0..3 {
        backoff.note_verdict_with(true, now, base, |wait| wait);
    }

    backoff.note_verdict_with(false, now, base, |wait| wait);
    backoff.note_verdict_with(true, now, base, |wait| wait);

    let first = probe_backoff::wait_after(base, 0);
    let held_back = backoff.held_back.map(|(_, wait)| wait);
    assert_eq!(
        held_back,
        Some(first),
        "the wait starts again at one heal interval"
    );
    kani::cover!(
        first < probe_backoff::wait_after(base, 3),
        "a longer wait before the reset is reachable"
    );
}
