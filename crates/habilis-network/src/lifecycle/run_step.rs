//! What the next live frame of a key does to its run of frames at the pace of our clock.

use std::time::Duration;

use habilis_network_util::unix_secs::UnixSecs;

use super::membership_update::{
    RUN_PACE_TOLERANCE, STEP_BACK_FRAMES, step_back_spacing, step_back_window,
};

/// The step of a run of live frames of one key (see `note_live_run`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunStep {
    /// The run breaks: this frame starts a run of one.
    Restart,
    /// The frame came too soon after the last one that counted: it counts for nothing, and the run stays.
    Hold,
    /// The frame is stamped later by the time that passed on our clock: it counts, and the run grows by one.
    Advance,
}

/// The stamps of two live frames of one key, on the clock of its author, in seconds.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Stamps {
    /// The frame that counted last.
    pub(crate) last: UnixSecs,
    /// The frame that comes now.
    pub(crate) next: UnixSecs,
}

impl RunStep {
    /// The count of a run after an advance: one more, and no more than the frames that make a run ready.
    pub(crate) fn grown(count: u8) -> u8 {
        count.saturating_add(1).min(STEP_BACK_FRAMES)
    }

    /// The step for a frame stamped `stamps.next` (of the clock of its author) that comes `waited` after the
    /// last frame that counted, which was stamped `stamps.last`. The gap of the stamps is the exact span from the last
    /// to the next, nothing for a stamp that goes back, which is a gap below the spacing.
    pub(crate) fn of(stamps: Stamps, waited: Duration) -> Self {
        if waited > step_back_window() {
            return Self::Restart;
        }
        if waited < step_back_spacing() {
            return Self::Hold;
        }
        let advanced = stamps.next.since(stamps.last).as_secs();
        let at_our_pace = advanced.abs_diff(waited.as_secs()) <= RUN_PACE_TOLERANCE.as_secs();
        let spacing_secs = step_back_spacing().as_secs();
        if advanced < spacing_secs || !at_our_pace {
            Self::Restart
        } else {
            Self::Advance
        }
    }
}

#[cfg(kani)]
mod proofs;
