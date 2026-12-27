//! A point of time that a rule compares with an earlier one, and the clocks that are one.

use std::time::Duration;

#[cfg(all(feature = "async-io", not(target_arch = "wasm32")))]
use tokio::time::Instant as RuntimeInstant;

/// A point of time on some clock. The engine runs on `Instant`, and a proof runs on a count of seconds, because
/// Kani cannot hold an `Instant`: the trait is the seam between the two, so a rule written over it is the same code
/// on both.
///
/// # Examples
///
/// The time from an earlier point to a later one, and nothing if the earlier point is the later.
///
/// ```
/// use std::time::Duration;
///
/// use habilis_network_util::clock::Instant;
/// use habilis_network_util::moment::Moment;
///
/// let start = Instant::now();
/// let later = start + Duration::from_secs(3);
/// assert_eq!(later.since(start), Duration::from_secs(3));
/// assert_eq!(start.since(later), Duration::ZERO);
/// ```
pub trait Moment: Copy {
    /// The time from `earlier` to `self`, nothing if `earlier` is later.
    #[must_use]
    fn since(self, earlier: Self) -> Duration;
}

impl Moment for web_time::Instant {
    fn since(self, earlier: Self) -> Duration {
        self.saturating_duration_since(earlier)
    }
}

/// The clock of the runtime, which is the clock of `n0_future::time` on a host.
#[cfg(all(feature = "async-io", not(target_arch = "wasm32")))]
impl Moment for RuntimeInstant {
    fn since(self, earlier: Self) -> Duration {
        self.saturating_duration_since(earlier)
    }
}
