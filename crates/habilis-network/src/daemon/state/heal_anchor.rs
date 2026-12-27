//! When the heal tick last ran, on both clocks.

use crate::daemon::heal;
use crate::protocol::UnixSecs;
use crate::util::clock::Instant;
use crate::util::tuning;

/// When the heal tick last ran. The heal tick handles the wake of the process. A sleep stops the monotonic clock, and
/// every ticker with it, so the next heal tick can be a whole period away when the process wakes.
#[derive(Clone, Copy, Debug)]
pub(crate) struct HealAnchor {
    pub(crate) mono: Instant,
    pub(crate) wall: UnixSecs,
}

impl HealAnchor {
    pub(crate) fn now() -> Self {
        Self {
            mono: Instant::now(),
            wall: UnixSecs::now(),
        }
    }

    /// Whether the process slept between this and `now`, so that no heal tick has handled the wake yet.
    pub(crate) fn slept_before(&self, now: &Self) -> bool {
        heal::is_wall_resume(
            now.wall.since(self.wall),
            now.mono.duration_since(self.mono),
            tuning::heal_stall_threshold(),
        )
    }
}
