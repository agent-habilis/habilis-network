//! Kani proofs of the fetch of one value, for every phase, refusal and clock.

use crate::chunk_fetch::fetch_state::{FetchEntry, Phase, Refusal};

/// A symbolic entry, with a count of ticks for the time: any phase, with a refusal or none.
fn any_entry() -> FetchEntry<u8> {
    let kind: u8 = kani::any();
    let phase = match kind % 3 {
        0 => Phase::Idle,
        1 => Phase::Running { size: kani::any() },
        _ => Phase::Waits { until: kani::any() },
    };
    let refusal = if kani::any() {
        Some(Refusal {
            reason: "a reason",
            for_good: kani::any(),
        })
    } else {
        None
    };
    FetchEntry { phase, refusal }
}

/// A fetch that runs is never due, a wait blocks until its end and not after it, and a refusal for good blocks for
/// ever; an entry with none of the three is due.
#[kani::proof]
fn a_fetch_is_due_only_when_none_runs_none_waits_and_no_refusal_is_for_good() {
    let entry = any_entry();
    let now: u8 = kani::any();

    let blocked = entry.blocked(now);

    let running = entry.running_size().is_some();
    let for_good = entry.refusal.is_some_and(|refusal| refusal.for_good);
    let waits = matches!(entry.phase, Phase::Waits { until } if now < until);
    assert_eq!(
        blocked,
        running || waits || for_good,
        "a fetch is blocked exactly when one runs, a wait runs, or the bytes were refused for good"
    );
    kani::cover!(!blocked, "a fetch that is due");
    kani::cover!(running, "a fetch that runs");
    kani::cover!(waits, "a wait");
    kani::cover!(for_good, "a refusal for good");
}

/// A fetch that failed always waits, and a refusal that can change always waits too, so a value is never fetched in a
/// tight loop; a refusal for good rests and is never due again. The first refusal of a value is told once.
#[kani::proof]
fn a_failed_fetch_always_waits_and_a_refusal_for_good_never_starts_again() {
    let entry = any_entry();
    let until: u8 = kani::any();
    let retry_until: u8 = kani::any();
    let for_good: bool = kani::any();
    let now: u8 = kani::any();
    let refusal = Refusal {
        reason: "a reason",
        for_good,
    };

    let failed = entry.failed(until);
    let (refused, first) = entry.refused(refusal, retry_until);

    assert_eq!(
        failed.phase,
        Phase::Waits { until },
        "a fetch that failed waits"
    );
    assert_eq!(refused.refusal, Some(refusal), "the refusal is kept");
    assert_eq!(
        first,
        entry.refusal.is_none(),
        "only the first refusal of a value is the first"
    );
    if for_good {
        assert!(
            refused.blocked(now),
            "a refusal for good blocks at every time"
        );
        assert_eq!(refused.phase, Phase::Idle, "a refusal for good rests");
    } else {
        assert_eq!(
            refused.phase,
            Phase::Waits { until: retry_until },
            "a refusal that can change waits"
        );
    }
    kani::cover!(first, "the first refusal");
    kani::cover!(!first, "a later refusal");
}
