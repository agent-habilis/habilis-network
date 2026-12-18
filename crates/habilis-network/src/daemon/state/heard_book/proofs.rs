//! Kani proofs of the last-heard record of a peer, for every pair of instants.

use std::time::Duration;

use crate::daemon::state::heard_book::Heard;

/// The span between two small instants.
fn elapsed(now: u8, at: u8) -> Duration {
    Duration::from_secs(u64::from(now.saturating_sub(at)))
}

/// A forgiveness moves the mark and never the real instant, a frame moves both to the same instant, and the
/// roster never reads an instant that is newer than the mark after a frame: the real instant is the fact.
#[kani::proof]
fn a_forgiveness_moves_the_mark_never_the_real_instant_and_a_frame_moves_both() {
    let mark: u8 = kani::any();
    let real: u8 = kani::any();
    let now: u8 = kani::any();
    let heard = Heard { mark, real };

    let forgiven = heard.forgiven_at(now);
    let refreshed = Heard::at(now);

    assert_eq!(forgiven.real, real, "a forgiveness leaves the real instant");
    assert_eq!(
        forgiven.mark, now,
        "a forgiveness gives a full timeout from now"
    );
    assert_eq!(
        refreshed,
        Heard {
            mark: now,
            real: now
        },
        "a frame moves the mark and the real instant to the same instant"
    );
    kani::cover!(
        real != now && forgiven.mark != forgiven.real,
        "a forgiven peer whose two instants differ"
    );
    kani::cover!(
        refreshed.mark == refreshed.real,
        "a peer that was just heard"
    );
}

/// A peer is silent exactly when the span since its mark passes the timeout, and a forgiven peer is silent
/// for no timeout at the instant of the forgiveness.
#[kani::proof]
fn a_peer_is_silent_exactly_past_the_timeout_and_a_forgiven_peer_is_not() {
    let mark: u8 = kani::any();
    let real: u8 = kani::any();
    let now: u8 = kani::any();
    let seconds: u8 = kani::any();
    let timeout = Duration::from_secs(u64::from(seconds));
    let heard = Heard { mark, real };

    let silent = heard.is_silent(now, timeout, elapsed);

    assert_eq!(
        silent,
        now.saturating_sub(mark) > seconds,
        "silent exactly when the span since the mark is past the timeout"
    );
    assert!(
        !heard.forgiven_at(now).is_silent(now, timeout, elapsed),
        "a forgiven peer has a full timeout from now"
    );
    kani::cover!(silent, "a silent peer");
    kani::cover!(
        !silent && now > mark,
        "a peer that is behind and not yet silent"
    );
}
