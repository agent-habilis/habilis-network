//! When the relay gate reads the paths of a connection again, and when it says why it refuses.

use std::time::Duration;

/// What the relay gate does about the paths of its connection on one call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Reading {
    /// The rule allows the relay: the cell is admitted, and the paths are never read.
    NotNeeded,
    /// The last reading is recent enough: its paths stand.
    Reuse,
    /// There is no reading, or it is old: the paths are read again.
    Reread,
}

impl Reading {
    /// The step of a call. `age` is how old the last reading is, if there is one. A rule that allows the relay never reads.
    /// A reading that is `recheck` old or older is read again, and one that is younger stands.
    pub(super) fn of(allow_relay: bool, age: Option<Duration>, recheck: Duration) -> Self {
        match age {
            _ if allow_relay => Self::NotNeeded,
            Some(age) if age < recheck => Self::Reuse,
            Some(_) | None => Self::Reread,
        }
    }

    /// Whether a refusal is worth a log line: only a refusal, and only when it is new, a fresh reading or a verdict that
    /// moved. A call that reuses a reading and says no again is silent, so the cell path allocates nothing.
    pub(super) fn logs(self, last_admitted: Option<bool>, admitted: bool) -> bool {
        let changed = self == Self::Reread || last_admitted != Some(admitted);
        !admitted && changed
    }
}

#[cfg(kani)]
mod proofs;
