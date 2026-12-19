//! A second on a clock that starts at zero, so a proof or a test needs no `Instant`.

use std::time::Duration;

use crate::util::moment::Moment;

/// A second on a clock that starts at zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Second(pub(super) u8);

impl Moment for Second {
    fn since(self, earlier: Self) -> Duration {
        Duration::from_secs(u64::from(self.0.saturating_sub(earlier.0)))
    }
}
